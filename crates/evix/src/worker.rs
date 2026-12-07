#[cfg(feature = "flake")]
use std::{collections::BTreeSet, env, path::Path};
use std::{
  fs::File,
  io::{self, BufReader, BufWriter, Write as _},
  mem::MaybeUninit,
  os::fd::{AsFd as _, OwnedFd},
  sync::Arc,
};

use misstep::{OptionExt as _, Result, ResultExt as _, bail};
use nix_bindings::{Context, EvalState, EvalStateBuilder, Store, Value};
use tracing::{debug, trace, warn};

#[cfg(feature = "flake")] use crate::Config;
use crate::{
  AutoArg,
  Input,
  fork::{self, ForkSlot, Forker},
  remote_proto::{
    ClientMessage,
    ServerMessage,
    read_local_client_blocking,
    write_server_blocking,
  },
  worker_config::WorkerConfig,
  worker_process::WorkerStatus,
};

/// Worker entrypoint.
///
/// Reads the worker setup from stdin, initializes the Nix evaluation state,
/// then loops: receive an attribute path from the master, evaluate it, and
/// write the resulting [`Event`] back to stdout. Exits when the master sends
/// shutdown or when the memory limit is exceeded.
#[expect(
  clippy::arc_with_non_send_sync,
  reason = "nix-bindings evaluation APIs require Arc-backed handles; worker \
            state stays inside one worker subprocess task"
)]
pub fn run() -> Result<()> {
  let (mut reader, mut writer) = channel(
    io::stdin().as_fd().try_clone_to_owned()?,
    io::stdout().as_fd().try_clone_to_owned()?,
  );

  let config = match read_local_client_blocking(&mut reader)? {
    ClientMessage::Setup { config, .. } => config,
    other => bail!("worker expected setup message, got {other:?}"),
  };
  debug!("worker initialized");

  let ctx = Arc::new(Context::new().context("Nix context")?);
  // Nix caches misses for an hour, hiding paths sibling workers just added.
  ctx
    .set_setting("narinfo-cache-negative-ttl", "0")
    .context("disabling the negative path info cache")?;
  let store = Arc::new(Store::open(&ctx, None).context("Nix store")?);
  let mut forker = Forker::from_env(&store, config.max_memory_size)?;
  let eval_options = crate::eval::EvalOptions::from(&config);
  let state = build_eval_state(&ctx, &store)?;
  let auto_args = build_auto_args(&state, &config.auto_args)?;
  let auto_ref = auto_args.as_ref();

  let root = eval_root(&ctx, &state, &store, &config, auto_ref)?;
  let helpers = crate::eval::EvalHelpers::new(&state, &store)?;

  forker.start_clock();
  write_server_blocking(&mut writer, &ServerMessage::Ready)?;

  let mut completed = 0;
  loop {
    let path = match read_local_client_blocking(&mut reader)? {
      ClientMessage::Work(path) => path,
      ClientMessage::Shutdown => {
        debug!("received shutdown command, worker exiting");
        break;
      },
      ClientMessage::Setup { .. } => bail!("worker setup sent twice"),
    };
    let attr = path.join(".");
    trace!(attr = %attr, "evaluating attribute");

    let response = crate::eval::process_attr(
      &state,
      &store,
      &root,
      &path,
      auto_ref,
      &eval_options,
      &helpers,
    );
    write_server_blocking(
      &mut writer,
      &ServerMessage::Event(Box::new(response)),
    )?;

    let max_rss_kb = get_maxrss_kb().context("checking worker memory usage")?;
    if should_restart(max_rss_kb, config.max_memory_size) {
      warn!(
        max_rss_kb = max_rss_kb,
        "memory limit exceeded, worker restarting"
      );
      write_server_blocking(
        &mut writer,
        &ServerMessage::Status(WorkerStatus::Restart),
      )?;
      return Ok(());
    }

    write_server_blocking(
      &mut writer,
      &ServerMessage::Status(WorkerStatus::Ready),
    )?;

    completed += 1;
    forker.reap();
    if let Some(ForkSlot { socket, stderr }) =
      forker.fork_due(&ctx, completed, max_rss_kb)?
    {
      (reader, writer) = channel(socket.try_clone()?, socket);
      fork::detach_stdio(stderr)?;
      writer.write_all(&std::process::id().to_le_bytes())?;
      write_server_blocking(&mut writer, &ServerMessage::Ready)?;
    }
  }

  Ok(())
}

fn channel(
  read: OwnedFd,
  write: OwnedFd,
) -> (BufReader<File>, BufWriter<File>) {
  (
    BufReader::new(File::from(read)),
    BufWriter::new(File::from(write)),
  )
}

/// Build a new [`EvalState`] from the given store with flake settings attached,
/// so every input kind can call `builtins.getFlake`.
fn build_eval_state(
  _ctx: &Arc<Context>,
  store: &Arc<Store>,
) -> Result<EvalState> {
  let builder = EvalStateBuilder::new(store).context("eval state builder")?;

  #[cfg(feature = "flake")]
  let mut builder = builder;

  #[cfg(feature = "flake")]
  {
    let fs = nix_bindings::flake::FlakeSettings::new(_ctx)
      .context("flake settings")?;
    builder = builder
      .with_flake_settings(&fs)
      .context("applying flake settings")?;
  }

  builder.build().context("building eval state").erase()
}

/// Evaluate the configured input (flake, expr, or file) and return the root
/// value against which attribute paths are resolved.
fn eval_root<'s>(
  ctx: &Arc<Context>,
  state: &'s EvalState,
  _store: &Store,
  config: &WorkerConfig,
  auto_args: Option<&Value<'s>>,
) -> Result<Value<'s>> {
  match &config.input {
    Input::Flake(flake_ref) => {
      #[cfg(feature = "flake")]
      {
        eval_flake(
          ctx,
          state,
          _store,
          flake_ref,
          &config.override_inputs,
          config.locked_flake_json.as_deref(),
        )
      }
      #[cfg(not(feature = "flake"))]
      eval_flake(ctx, state, flake_ref, &config.override_inputs)
    },
    Input::Expr(expr) => {
      let v = state
        .eval_from_string(expr, "<cmdline>")
        .context("evaluating expression")?;
      Ok(state.auto_call_function(auto_args, &v)?)
    },
    Input::File(file) => {
      let v = state.eval_from_file(file).context("evaluating file")?;
      Ok(state.auto_call_function(auto_args, &v)?)
    },
  }
}

/// Parse a flake reference, lock it (applying any input overrides), and return
/// the locked flake's output attrs, optionally narrowed by a fragment.
#[cfg(feature = "flake")]
fn eval_flake<'s>(
  ctx: &Arc<Context>,
  state: &'s EvalState,
  store: &Store,
  flake_ref_str: &str,
  override_inputs: &[(String, String)],
  locked_flake_json: Option<&str>,
) -> Result<Value<'s>> {
  use nix_bindings::flake::{FetchersSettings, ImportedLockedFlake};

  let flake_settings = flake_settings(ctx)?;
  let fetchers = FetchersSettings::new(ctx).context("fetcher settings")?;
  let parse_flags = flake_parse_flags(ctx, &flake_settings)?;
  let (flake_ref, fragment) = parse_flake_ref(
    ctx,
    &fetchers,
    &flake_settings,
    &parse_flags,
    flake_ref_str,
  )
  .context("parsing flake reference")?;

  let outputs = if let Some(json) = locked_flake_json {
    allow_imported_flake_paths(state, store, json)?;
    let imported = ImportedLockedFlake::import_json(ctx, &fetchers, json)
      .context("importing locked flake graph")?;
    imported
      .output_attrs(&flake_settings, state)
      .context("flake outputs")
  } else {
    let env = FlakeEnv {
      ctx,
      fetchers: &fetchers,
      settings: &flake_settings,
      parse_flags: &parse_flags,
    };
    let locked =
      lock_flake(&env, state, flake_ref_str, override_inputs, &flake_ref)?;
    locked
      .output_attrs(&flake_settings, state)
      .context("flake outputs")
  }?;

  if fragment.is_empty() {
    return Ok(outputs);
  }

  let mut current: Value<'s> = outputs;
  for part in fragment.split('.') {
    let next = {
      let raw = current
        .get_attr(part)
        .with_context(|| format!("fragment attr {part:?}"))?;
      state
        .auto_call_function(None, &raw)
        .with_context(|| format!("auto-calling fragment {part:?}"))?
    };
    current = next;
  }
  Ok(current)
}

/// Restore the source paths that locking whitelisted in the master's
/// evaluation state. `callFlake` reads these paths directly, so an imported
/// graph otherwise fails under `restrict-eval` in a fresh worker state.
#[cfg(feature = "flake")]
fn allow_imported_flake_paths(
  state: &EvalState,
  store: &Store,
  json: &str,
) -> Result<()> {
  for root in locked_source_roots(store, json)? {
    state.allow_store_path(&root)?;
  }
  Ok(())
}

/// Nix 2.36 no longer copies locked inputs to the store, but workers read the
/// exported node paths from it.
#[cfg(feature = "flake")]
fn copy_locked_sources(
  state: &EvalState,
  store: &Store,
  json: &str,
) -> Result<()> {
  for root in locked_source_roots(store, json)? {
    if store.is_valid_path(&store.store_path(&root)?) {
      continue;
    }

    let name = root
      .rsplit('/')
      .next()
      .and_then(|base| base.split_once('-'))
      .map(|(_, name)| name)
      .context("locked flake node path has no store path name")?;
    if root.contains(['"', '\\', '$']) {
      bail!("locked flake node path {root:?} cannot be quoted in Nix");
    }

    let copied = state
      .eval_from_string(
        &format!(
          r#"builtins.path {{ path = /. + "{root}"; name = "{name}"; }}"#
        ),
        "<evix>",
      )
      .and_then(|value| value.as_string())
      .with_context(|| format!("copying locked source {root} to the store"))?;
    if copied != root {
      bail!("locked source {root} was copied to {copied}");
    }
  }
  Ok(())
}

#[cfg(feature = "flake")]
fn locked_source_roots(store: &Store, json: &str) -> Result<BTreeSet<String>> {
  let graph: serde_json::Value =
    serde_json::from_str(json).context("parsing locked flake graph")?;
  let Some(paths) = graph.get("nodePaths").and_then(|paths| paths.as_object())
  else {
    bail!("locked flake graph is missing node paths")
  };

  let store_dir = store.store_dir().context("reading Nix store directory")?;
  let mut roots = BTreeSet::new();
  for path in paths.values() {
    let path = path
      .as_str()
      .context("locked flake node path is not a string")?;
    let relative = path
      .strip_prefix(&store_dir)
      .and_then(|path| path.strip_prefix('/'))
      .context("locked flake node path is outside the worker store")?;
    let name = relative
      .split('/')
      .next()
      .filter(|name| !name.is_empty())
      .context("locked flake node path is missing its store path")?;
    roots.insert(format!("{store_dir}/{name}"));
  }
  Ok(roots)
}

#[cfg(feature = "flake")]
#[expect(
  clippy::arc_with_non_send_sync,
  reason = "nix-bindings lock/export APIs require Arc-backed context and \
            store handles; this blocking helper keeps them on one thread"
)]
pub(crate) fn export_locked_flake(config: &Config) -> Result<Option<String>> {
  let Input::Flake(flake_ref_str) = &config.input else {
    return Ok(None);
  };

  let ctx = Arc::new(Context::new().context("Nix context")?);
  let store = Arc::new(Store::open(&ctx, None).context("Nix store")?);
  let state = build_eval_state(&ctx, &store)?;

  let flake_settings = flake_settings(&ctx)?;
  let fetchers = nix_bindings::flake::FetchersSettings::new(&ctx)
    .context("fetcher settings")?;
  let parse_flags = flake_parse_flags(&ctx, &flake_settings)?;
  let (flake_ref, _fragment) = parse_flake_ref(
    &ctx,
    &fetchers,
    &flake_settings,
    &parse_flags,
    flake_ref_str,
  )
  .context("parsing flake reference")?;
  let env = FlakeEnv {
    ctx:         &ctx,
    fetchers:    &fetchers,
    settings:    &flake_settings,
    parse_flags: &parse_flags,
  };
  let locked = lock_flake(
    &env,
    &state,
    flake_ref_str,
    &config.override_inputs,
    &flake_ref,
  )?;

  let json = locked
    .export_json()
    .context("exporting locked flake graph")?;
  copy_locked_sources(&state, &store, &json)?;
  Ok(Some(json))
}

#[cfg(feature = "flake")]
struct FlakeEnv<'a> {
  ctx:         &'a Arc<Context>,
  fetchers:    &'a nix_bindings::flake::FetchersSettings,
  settings:    &'a Arc<nix_bindings::flake::FlakeSettings>,
  parse_flags: &'a nix_bindings::flake::FlakeReferenceParseFlags,
}

#[cfg(feature = "flake")]
#[expect(
  clippy::arc_with_non_send_sync,
  reason = "nix-bindings flake APIs require Arc-backed settings handles; \
            callers keep them local to one evaluation"
)]
fn flake_settings(
  ctx: &Arc<Context>,
) -> Result<Arc<nix_bindings::flake::FlakeSettings>> {
  Ok(Arc::new(
    nix_bindings::flake::FlakeSettings::new(ctx).context("flake settings")?,
  ))
}

#[cfg(feature = "flake")]
fn flake_parse_flags(
  ctx: &Arc<Context>,
  flake_settings: &Arc<nix_bindings::flake::FlakeSettings>,
) -> Result<nix_bindings::flake::FlakeReferenceParseFlags> {
  let base_dir =
    env::current_dir().context("resolving flake base directory")?;
  let flags =
    nix_bindings::flake::FlakeReferenceParseFlags::new(ctx, flake_settings)
      .context("parse flags")?;
  let Some(base_dir) = base_dir.to_str() else {
    return Ok(flags);
  };
  flags
    .set_base_directory(base_dir)
    .with_context(|| format!("setting flake base directory {base_dir}"))
    .erase()
}

#[cfg(feature = "flake")]
fn parse_flake_ref(
  ctx: &Arc<Context>,
  fetchers: &nix_bindings::flake::FetchersSettings,
  flake_settings: &Arc<nix_bindings::flake::FlakeSettings>,
  parse_flags: &nix_bindings::flake::FlakeReferenceParseFlags,
  flake_ref: &str,
) -> Result<(nix_bindings::flake::FlakeReference, String)> {
  Ok(nix_bindings::flake::FlakeReference::parse(
    ctx,
    fetchers,
    flake_settings,
    parse_flags,
    flake_ref,
  )?)
}

#[cfg(feature = "flake")]
fn lock_flake(
  env: &FlakeEnv<'_>,
  state: &EvalState,
  flake_ref_str: &str,
  override_inputs: &[(String, String)],
  flake_ref: &nix_bindings::flake::FlakeReference,
) -> Result<nix_bindings::flake::LockedFlake> {
  let local_flake = is_local_flake_reference(flake_ref_str);
  let mut lock_flags =
    nix_bindings::flake::LockFlags::new(env.ctx, env.settings)
      .context("lock flags")?
      .set_mode(flake_lock_mode(local_flake))
      .context("setting lock mode")?;
  for (name, value) in override_inputs {
    let (override_ref, _fragment) = parse_flake_ref(
      env.ctx,
      env.fetchers,
      env.settings,
      env.parse_flags,
      value,
    )
    .with_context(|| {
      format!("parsing --override-input {name} reference {value:?}")
    })?;
    lock_flags = lock_flags
      .add_input_override(name, &override_ref)
      .with_context(|| format!("applying --override-input {name}"))?;
  }

  nix_bindings::flake::LockedFlake::lock(
    env.ctx,
    env.fetchers,
    env.settings,
    state,
    &lock_flags,
    flake_ref,
  )
  .context(if local_flake {
    "locking local flake with an up-to-date flake.lock"
  } else {
    "locking flake"
  })
  .erase()
}

#[cfg(feature = "flake")]
fn flake_lock_mode(local_flake: bool) -> nix_bindings::flake::LockMode {
  if local_flake {
    nix_bindings::flake::LockMode::Check
  } else {
    nix_bindings::flake::LockMode::Virtual
  }
}

#[cfg(feature = "flake")]
pub(crate) fn is_local_flake_reference(reference: &str) -> bool {
  let path = reference
    .strip_prefix("path:")
    .unwrap_or(reference)
    .split_once('#')
    .map_or(reference, |(path, _)| path);

  path.is_empty()
    || path == "."
    || path == ".."
    || path.starts_with("./")
    || path.starts_with("../")
    || Path::new(path).is_absolute()
}

#[cfg(not(feature = "flake"))]
fn eval_flake<'s>(
  _ctx: &Arc<Context>,
  _state: &'s EvalState,
  flake_ref_str: &str,
  _override_inputs: &[(String, String)],
) -> Result<Value<'s>> {
  bail!(
    "flake input {flake_ref_str:?} requires evix to be built with the \
     \"flake\" feature"
  )
}

/// Build an attrset from the configured `--arg` / `--argstr` pairs for
/// injection into auto-called functions.
///
/// # Returns
///
/// `None` when there are no args.
fn build_auto_args<'s>(
  state: &'s EvalState,
  args: &[(String, AutoArg)],
) -> Result<Option<Value<'s>>> {
  if args.is_empty() {
    return Ok(None);
  }

  let mut pairs: Vec<(String, Value<'s>)> = Vec::new();

  for (name, arg) in args {
    let val = match arg {
      AutoArg::Expr(expr) => {
        state
          .eval_from_string(expr, "<arg>")
          .with_context(|| format!("--arg {name}"))?
      },
      AutoArg::Str(s) => {
        state
          .make_string(s)
          .with_context(|| format!("--argstr {name}"))?
      },
    };
    pairs.push((name.clone(), val));
  }

  let pair_refs: Vec<(&str, &Value<'_>)> =
    pairs.iter().map(|(k, v)| (k.as_str(), v)).collect();
  let attrs = state
    .make_attrs(&pair_refs)
    .context("building auto-args attrset")?;
  Ok(Some(attrs))
}

fn should_restart(max_rss_kb: usize, max_memory_mb: usize) -> bool {
  max_rss_kb > max_memory_mb.saturating_mul(1024)
}

fn get_maxrss_kb() -> Result<usize> {
  let mut usage = MaybeUninit::<libc::rusage>::uninit();
  // SAFETY: `usage.as_mut_ptr()` is a valid, non-null pointer to writable
  // storage for `libc::rusage`. `getrusage` fully initializes it on success,
  // which is checked before `assume_init`.
  let result =
    unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
  if result == -1 {
    return Err(std::io::Error::last_os_error())
      .context("getrusage(RUSAGE_SELF)")
      .erase();
  }
  // SAFETY: a successful `getrusage` call initializes the entire `rusage`.
  let usage = unsafe { usage.assume_init() };
  let rss = usize::try_from(usage.ru_maxrss)
    .context("getrusage returned a negative ru_maxrss")?;
  if cfg!(target_os = "macos") {
    Ok(rss / 1024)
  } else {
    Ok(rss)
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[cfg(feature = "flake")]
  #[test]
  fn local_flake_refs_require_checked_locks() {
    use nix_bindings::flake::LockMode;

    assert_eq!(flake_lock_mode(true), LockMode::Check);
    assert!(is_local_flake_reference(".#hydraJobs"));
    assert!(is_local_flake_reference("#hydraJobs"));
    assert!(is_local_flake_reference("path:/tmp/evix-fixture#hydraJobs"));
    assert!(is_local_flake_reference("../fixture#jobs"));
  }

  #[cfg(feature = "flake")]
  #[test]
  fn non_path_flake_refs_keep_virtual_locks() {
    use nix_bindings::flake::LockMode;

    assert_eq!(flake_lock_mode(false), LockMode::Virtual);
    assert!(!is_local_flake_reference("github:NixOS/nixpkgs#hello"));
  }
}
