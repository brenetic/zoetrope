//! zoetrope — visualize coding-agent sessions as a live flow graph.
//!
//! CLI (hand-rolled over `std::env::args`, no clap):
//!
//! ```text
//! zoe                       follow the current project's live session
//! zoe <file.jsonl>          replay a recording, played from the start
//! zoe <id>                  replay a session by id (or a unique prefix)
//! zoe <dir>                 follow another project's live session
//! zoe <file> --follow       follow a file's live edge instead of replaying
//! zoe <file> --speed N      playback speed multiplier (default 8.0)
//! zoe --provider <name> ... force the transcript format instead of detecting it
//! zoe inspect <file|id|dir> headless: print the session tree + info
//! zoe workflow [<bead-id>] [--record <file>] [--tracker <path>] [--worktree <path>]
//! ```

use std::path::PathBuf;

use anyhow::{Context, Result, anyhow, bail};
use tokio::sync::mpsc;

use zoetrope::opencode;
use zoetrope::provider::{Provider, ReadMode, Target, open};
use zoetrope::state::session::SessionModel;
use zoetrope::state::session::{AgentKind, ToolState};
use zoetrope::state::{App, Mode};
use zoetrope::tailer::{OpencodeTarget, TailRequest, UiEvent};
use zoetrope::{tailer, tui};

/// Channel capacity for the bounded request/event channels.
const CHANNEL_CAP: usize = 32;

/// Parsed CLI invocation.
///
/// One TUI command (`View`) over the unified timeline engine, plus the headless
/// `Inspect`. The launch only sets defaults: *what* to open and *where the
/// playhead starts*. Everything (scrub, follow, go-live, pause) is available
/// once running, regardless of how it launched.
#[derive(Debug, Clone)]
pub enum Cli {
    /// View a session in the TUI. `target`: a session file (replay it from the
    /// start), a project dir (follow its live session), a session id, or
    /// `None` (the current project). `follow` starts at the live edge instead
    /// of replaying. `provider` forces the format instead of detecting it.
    View {
        target: Option<String>,
        follow: bool,
        speed: f64,
        provider: Option<Provider>,
        opencode: bool,
    },
    /// Headless: parse and print the session tree + info; no TUI. The target
    /// resolves like `View`'s: a file, a session id, or a project directory.
    Inspect {
        target: String,
        provider: Option<Provider>,
        opencode: bool,
    },
    /// Read-only overview across several stages and agents. A Beads run root, a
    /// coordinator's JSON record, or neither (agents grouped by Herdr place).
    Workflow {
        bead: Option<String>,
        record: Option<PathBuf>,
        tracker: Option<PathBuf>,
        worktree: Option<PathBuf>,
        refresh_secs: u64,
    },
}

/// Default replay speed multiplier.
const DEFAULT_REPLAY_SPEED: f64 = 8.0;

const USAGE: &str = "\
zoetrope — visualize coding-agent sessions as a flow graph

USAGE:
    zoe                     follow the current project's live session
    zoe <file.jsonl>        replay a recording, played from the start
    zoe <id>                replay a session by id, or a unique prefix of one
    zoe <dir>               follow another project's live session
    zoe <file> --follow     follow a file's live edge instead of replaying
    zoe <file> --speed N    playback speed (default 8.0)
    zoe --opencode          select an OpenCode session
    zoe --provider <name>   force the format (claude, codex) instead of detecting it
    zoe inspect <file|id>   headless: print the session tree + info
    zoe workflow [<bead>]   read-only overview of a workflow run, or agents
    zoe workflow --record <file>  overview from a coordinator's JSON record
    zoe workflow <bead> --tracker <path> [--worktree <path>]
                             use a Beads workspace outside the target worktree
    zoe --version           print the version and exit

Once open, scrub/follow/pause/go-live are available no matter how you launched.";

const DEFAULT_WORKFLOW_REFRESH_SECS: u64 = 5;

/// Parse `std::env::args` into a [`Cli`]. Returns a usage error on bad input.
fn parse_cli(args: impl Iterator<Item = String>) -> Result<Cli> {
    // Skip argv[0].
    let mut args = args.skip(1).peekable();

    let provider_flag = |args: &mut std::iter::Peekable<_>| -> Result<Option<Provider>> {
        let v: String = args
            .next()
            .ok_or_else(|| anyhow!("--provider requires a name\n\n{USAGE}"))?;
        Provider::parse(&v)
            .map(Some)
            .ok_or_else(|| anyhow!("unknown provider {v:?}; known: claude, codex"))
    };

    // `inspect <file>` is the one distinct (headless) subcommand.
    if args.peek().map(String::as_str) == Some("inspect") {
        args.next();
        let mut target: Option<String> = None;
        let mut provider = None;
        let mut opencode = false;
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--provider" => provider = provider_flag(&mut args)?,
                "--opencode" => opencode = true,
                other if other.starts_with('-') => bail!("unknown flag {other:?}\n\n{USAGE}"),
                _ => {
                    if target.is_some() {
                        bail!("inspect takes a single target argument\n\n{USAGE}");
                    }
                    target = Some(arg);
                }
            }
        }
        let target = match target {
            Some(t) => t,
            None if opencode => String::new(),
            None => bail!("inspect requires a target\n\n{USAGE}"),
        };
        return Ok(Cli::Inspect {
            target,
            provider,
            opencode,
        });
    }

    // `workflow` is its own read-only view; it does not touch the session graph.
    if args.peek().map(String::as_str) == Some("workflow") {
        args.next();
        let mut bead: Option<String> = None;
        let mut record: Option<PathBuf> = None;
        let mut tracker: Option<PathBuf> = None;
        let mut worktree: Option<PathBuf> = None;
        let mut refresh_secs = DEFAULT_WORKFLOW_REFRESH_SECS;
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "-h" | "--help" => {
                    println!("{USAGE}");
                    std::process::exit(0);
                }
                "--record" => {
                    let v = args
                        .next()
                        .ok_or_else(|| anyhow!("--record requires a path\n\n{USAGE}"))?;
                    record = Some(PathBuf::from(v));
                }
                "--tracker" => {
                    let v = args
                        .next()
                        .ok_or_else(|| anyhow!("--tracker requires a path\n\n{USAGE}"))?;
                    tracker = Some(PathBuf::from(v));
                }
                "--worktree" => {
                    let v = args
                        .next()
                        .ok_or_else(|| anyhow!("--worktree requires a path\n\n{USAGE}"))?;
                    worktree = Some(PathBuf::from(v));
                }
                "--refresh" => {
                    let v = args
                        .next()
                        .ok_or_else(|| anyhow!("--refresh requires seconds\n\n{USAGE}"))?;
                    refresh_secs = v
                        .parse::<u64>()
                        .with_context(|| format!("invalid --refresh value: {v:?}"))?
                        .max(1);
                }
                other if other.starts_with('-') => bail!("unknown flag {other:?}\n\n{USAGE}"),
                _ => {
                    if bead.is_some() {
                        bail!("workflow takes a single bead id\n\n{USAGE}");
                    }
                    bead = Some(arg);
                }
            }
        }
        if record.is_some() && bead.is_some() {
            bail!("workflow takes either a bead id or --record, not both\n\n{USAGE}");
        }
        return Ok(Cli::Workflow {
            bead,
            record,
            tracker,
            worktree,
            refresh_secs,
        });
    }

    // Otherwise: an optional positional target + flags.
    let mut target: Option<String> = None;
    let mut follow = false;
    let mut speed = DEFAULT_REPLAY_SPEED;
    let mut provider = None;
    let mut opencode = false;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-h" | "--help" => {
                println!("{USAGE}");
                std::process::exit(0);
            }
            // Packaging depends on this: the Homebrew formula's `test do`
            // block runs `zoe --version`, and it has to exit 0.
            "-V" | "--version" => {
                println!("zoe {}", env!("CARGO_PKG_VERSION"));
                std::process::exit(0);
            }
            "--follow" => follow = true,
            "--speed" => {
                let v = args
                    .next()
                    .ok_or_else(|| anyhow!("--speed requires a number\n\n{USAGE}"))?;
                speed = v
                    .parse::<f64>()
                    .with_context(|| format!("invalid --speed value: {v:?}"))?;
                if !(speed.is_finite() && speed > 0.0) {
                    bail!("--speed must be a positive number, got {v:?}");
                }
            }
            "--provider" => provider = provider_flag(&mut args)?,
            "--opencode" => opencode = true,
            other if other.starts_with('-') => {
                bail!("unknown flag {other:?}\n\n{USAGE}");
            }
            _ => {
                if target.is_some() {
                    bail!("expected a single target argument\n\n{USAGE}");
                }
                target = Some(arg);
            }
        }
    }

    Ok(Cli::View {
        target,
        follow,
        speed,
        provider,
        opencode,
    })
}

/// Fully parse a session, every file of it, into a [`SessionModel`] and its
/// [`SessionInfo`](zoetrope::state::SessionInfo). Shared by `inspect`; the
/// live/replay path uses the tailer instead.
fn parse_session_fully(
    target: &Target,
    only: Option<Provider>,
) -> Result<(SessionModel, zoetrope::state::SessionInfo)> {
    let session = open(target, only)?;
    let mut model = SessionModel::new(session.id.clone());
    let mut info = zoetrope::state::SessionInfo::default();
    let p = session.provider;
    let mut apply = |mut statement: zoetrope::fact::Statement| {
        for f in statement.take_session_meta() {
            info.apply(&f);
        }
        for f in &statement.facts {
            model.apply_fact(f);
        }
    };
    // Order is not critical — the model is fold-order independent — so files
    // go in as the session lists them, root first.
    for f in session.every_file() {
        let text = std::fs::read_to_string(&f.path)
            .with_context(|| format!("reading {}", f.path.display()))?;
        match f.read {
            ReadMode::Tail => {
                let mut stream = p.stream_for(f);
                for statement in text.lines().filter_map(|l| stream.push(l)) {
                    apply(statement);
                }
            }
            ReadMode::Whole => {
                if let Some(statement) = p.sidecar(f, &text) {
                    apply(statement);
                }
            }
        }
    }

    // Group nodes have no direct completion signal — roll them up from their
    // children once everything is folded.
    model.recompute_group_status();

    // Interactive agents (main, forks) have no completion signal: derive
    // their liveness against the wall clock — `inspect` is a point-in-time
    // view, so a recently active session shows `running`, a long-quiet one `idle`.
    model.recompute_liveness(Some(chrono::Utc::now()));

    Ok((model, info))
}

/// Run the `inspect` subcommand: fully parse the session and print a tree to
/// stdout. Returns an error (non-zero exit) on an unreadable file. This is the
/// headless smoke test — no TTY required.
async fn run_inspect(target: String, provider: Option<Provider>) -> Result<()> {
    let target = resolve_target(target)?;
    let (model, info) = parse_session_fully(&target, provider)?;
    print!("{}", zoetrope::state::render::report(&model, &info));
    Ok(())
}

/// Headless inspect for an opencode session: resolve the DB, load the tree, and
/// print the same agent tree the Claude path prints. `target` is a session id, a
/// DB path, or a data dir.
async fn run_inspect_opencode(target: PathBuf) -> Result<()> {
    let target_str = target.to_string_lossy().to_string();

    // Resolve the DB path: an explicit DB/dir target, else the default data dir.
    let db_path = if opencode::db::is_opencode_target(&target) {
        opencode::db::resolve_db(&target)
            .ok_or_else(|| anyhow!("no opencode.db at {}", target.display()))?
    } else {
        opencode::db::default_data_dir()
            .map(|d| opencode::db::db_path(&d))
            .filter(|p| p.is_file())
            .ok_or_else(|| anyhow!("no opencode.db found in the default data dir"))?
    };

    let db = opencode::db::OpencodeDb::open(&db_path)?;

    // The session id: an explicit `ses_…` target, else the newest session for
    // the current directory (falling back to newest overall) - the SAME
    // resolution the TUI uses, so `inspect` and `--opencode` open the same
    // session.
    let session_id = if target_str.starts_with("ses_") {
        target_str
    } else {
        let cwd = std::env::current_dir().ok();
        let resolved = match cwd.as_deref() {
            Some(d) => db.latest_session_for_dir(d)?,
            None => db.latest_session()?,
        };
        resolved.ok_or_else(|| anyhow!("no opencode sessions found in {}", db_path.display()))?
    };

    let model = opencode::build_model(&db, &session_id)?
        .ok_or_else(|| anyhow!("opencode session not found: {session_id}"))?;

    println!("opencode session {} (opencode)", model.session_id);
    println!(
        "  {} agent(s), {} tool call(s)",
        model.agent_count(),
        model.tool_count(),
    );
    println!();
    print_agent_tree(&model, None, 0);
    Ok(())
}

/// Recursively print agents whose `parent` equals `parent`, in spawn order.
fn print_agent_tree(model: &SessionModel, parent: Option<&str>, depth: usize) {
    for id in model.spawn_order() {
        let Some(agent) = model.agent(id) else {
            continue;
        };
        if agent.parent.as_deref() != parent {
            continue;
        }

        let indent = "  ".repeat(depth + 1);
        let kind = match agent.kind {
            AgentKind::Main => "main",
            AgentKind::Subagent => "subagent",
            AgentKind::Group => "workflow",
        };
        // Single source: same wording + glyph the cards/panel use.
        let status = agent.status_word();
        let glyph = agent.status.glyph();

        let label = agent
            .agent_type
            .as_deref()
            .or(agent.description.as_deref())
            .unwrap_or(id);

        // Tool tallies.
        let mut ok = 0u32;
        let mut err = 0u32;
        let mut pending = 0u32;
        for t in agent.tool_calls() {
            match t.state {
                ToolState::Ok => ok += 1,
                ToolState::Err => err += 1,
                ToolState::Pending => pending += 1,
            }
        }

        println!("{indent}{glyph} [{kind}] {label}  ({status}) — id={id}");
        if let Some(desc) = &agent.description
            && agent.agent_type.is_some()
        {
            println!("{indent}    {desc}");
        }
        if let Some(model_name) = &agent.model {
            println!("{indent}    model: {model_name}");
        }
        println!(
            "{indent}    tools: {} ({ok}✓ {err}✗ {pending}⏳)   tokens: {}",
            agent.tool_calls().len(),
            agent.output_tokens
        );

        // Provenance: what triggered this agent (the panel's `↳ prompt`/`↳ thought`).
        if let Some(ctx) = model.provenance(agent) {
            if let Some(prompt) = model.provenance_prompt(ctx) {
                println!("{indent}    ↳ prompt: {prompt}");
            }
            if let Some(reasoning) = &ctx.reasoning {
                println!("{indent}    ↳ thought: {reasoning}");
            }
        }

        // Recurse into this agent's children (workflow groups have subagent
        // children, main has direct subagents + workflow groups).
        print_agent_tree(model, Some(id), depth + 1);
    }
}

/// Resolve an opencode `View` invocation and run the TUI over the opencode DB.
///
/// The `target` is interpreted as: an `opencode.db` file / data dir (follow the
/// latest session for the cwd), or an opencode session id (`ses_…`) to replay.
/// With no target, the newest session for the current directory is followed.
async fn run_tui_opencode(target: Option<PathBuf>, follow: bool, speed: f64) -> Result<()> {
    // Split the target into a DB path and an optional session id.
    let (db_path, session_id, dir, do_follow) = match target {
        // A DB file or data dir → follow the latest session for the cwd.
        Some(p) if opencode::db::is_opencode_target(&p) => {
            let db = opencode::db::resolve_db(&p)
                .ok_or_else(|| anyhow!("no opencode.db at {}", p.display()))?;
            let cwd = std::env::current_dir().ok();
            (db, None, cwd, true)
        }
        // A session id (`ses_…`) → replay that session (follow only if asked).
        Some(p) => {
            let id = p.to_string_lossy().to_string();
            if !id.starts_with("ses_") {
                bail!(
                    "not an opencode session id or DB: {id:?} (ids look like `ses_…`)\n\n{USAGE}"
                );
            }
            let db = opencode::db::default_data_dir()
                .map(|d| opencode::db::db_path(&d))
                .filter(|p| p.is_file())
                .ok_or_else(|| anyhow!("no opencode.db found in the default data dir"))?;
            (db, Some(id), None, follow)
        }
        // No target → show a picker (or follow the latest if the user chooses
        // "Latest (live)"). Resolved below so the picker can run first.
        None => {
            let db = opencode::db::default_data_dir()
                .map(|d| opencode::db::db_path(&d))
                .filter(|p| p.is_file())
                .ok_or_else(|| anyhow!("no opencode.db found in the default data dir"))?;
            let cwd = std::env::current_dir().ok();

            // Open the DB and offer a picker. One session → skip the prompt;
            // several → let the user choose (showing repo + last-active).
            let handle = opencode::db::OpencodeDb::open(&db)?;
            match opencode::picker::run(&handle, cwd.as_deref())? {
                // Follow the newest for the cwd, with auto-switch (session_id None).
                opencode::picker::Picked::Latest => (db, None, cwd, true),
                // Replay a chosen session from the start (not live-follow).
                opencode::picker::Picked::Session(id) => (db, Some(id), None, follow),
                // Cancelled: exit without launching the graph.
                opencode::picker::Picked::Cancelled => return Ok(()),
            }
        }
    };

    // Best-effort session id for the initial App identity (the feeder may
    // resolve/switch it). An empty id is fine — events stamp the real one.
    let initial_id = session_id.clone().unwrap_or_default();
    let mode = if do_follow { Mode::Live } else { Mode::Replay };

    let (tail_tx, tail_rx) = mpsc::channel::<TailRequest>(CHANNEL_CAP);
    let (ui_tx, ui_rx) = mpsc::channel::<UiEvent>(CHANNEL_CAP);

    let oc_target = OpencodeTarget {
        db_path,
        session_id,
        dir,
        follow: do_follow,
        speed,
    };

    tokio::spawn(async move {
        if let Err(e) = tailer::run_opencode_task(tail_rx, ui_tx.clone(), oc_target).await {
            let _ = ui_tx.send(UiEvent::Error(e.to_string())).await;
        }
    });

    let app = App::new(initial_id, mode);
    tui::run(app, tail_tx, ui_rx).await
}

/// Run the workflow overview. Every source read happens behind the view's
/// background refresh; this function only passes the scope and cadence.
async fn run_workflow(
    bead: Option<String>,
    record: Option<PathBuf>,
    tracker: Option<PathBuf>,
    worktree: Option<PathBuf>,
    refresh_secs: u64,
) -> Result<()> {
    let options = zoetrope::workflow::LoadOptions {
        record,
        bead,
        tracker,
        worktree,
    };
    zoetrope::workflow::run(options, std::time::Duration::from_secs(refresh_secs)).await
}

/// Resolve a `View` invocation into (session id, target, mode, feeder, speed),
/// then spawn the tailer and run the TUI.
///
/// A **file** or an **id** bulk-loads + tails (`replay` feeder); `--follow`
/// only changes the start position (head vs beginning) via the mode. A
/// **dir** (or no target → the current project) discovers the newest session
/// there, any provider, and live-tails it.
async fn run_tui(cli: Cli) -> Result<()> {
    let Cli::View {
        target,
        follow,
        speed,
        provider,
        opencode,
    } = cli
    else {
        unreachable!("inspect handled in main");
    };

    if opencode
        || target
            .as_deref()
            .is_some_and(|t| opencode::db::is_opencode_target(PathBuf::from(t).as_path()))
    {
        return run_tui_opencode(target.map(PathBuf::from), follow, speed).await;
    }
    let target = match target {
        Some(t) => resolve_target(t)?,
        None => Target::Here(std::env::current_dir().context("resolving current directory")?),
    };
    let (session_id, mode, replay, speed) = match &target {
        // A concrete file, or a stored session by id → bulk-load + tail. Paced
        // from the start unless `--follow` asks to ride the (possibly still
        // growing) edge.
        Target::Path(_) | Target::Id(_) => {
            let session_id = open(&target, provider)?.id;
            let mode = if follow { Mode::Live } else { Mode::Replay };
            (session_id, mode, true, speed)
        }
        // A directory (or none → cwd) → live: discover the newest session of
        // that project and follow it. (It need not exist yet; the tailer
        // waits.) The id is best-effort so stale events filter; the tailer
        // re-discovers and may switch.
        Target::Here(_) => {
            let session_id = open(&target, provider).map(|s| s.id).unwrap_or_default();
            (session_id, Mode::Live, false, DEFAULT_REPLAY_SPEED)
        }
    };

    // Bounded request/event channels for backpressure.
    let (tail_tx, tail_rx) = mpsc::channel::<TailRequest>(CHANNEL_CAP);
    let (ui_tx, ui_rx) = mpsc::channel::<UiEvent>(CHANNEL_CAP);

    // Kick off the watch before the tailer task starts consuming.
    tail_tx
        .send(TailRequest::Watch(target))
        .await
        .map_err(|_| anyhow!("tailer channel closed before start"))?;

    // Spawn the tailer task — owns all files of the watched session.
    tokio::spawn(async move {
        if let Err(e) = tailer::run(tail_rx, ui_tx.clone(), replay, speed, provider).await {
            let _ = ui_tx.send(UiEvent::Error(e.to_string())).await;
        }
    });

    let app = App::new(session_id, mode);
    tui::run(app, tail_tx, ui_rx).await
}

/// What a positional argument means: an existing file is a session's file, an
/// existing directory is a project to follow, anything shaped like a path
/// that does not exist is a typo, and the rest is a session id or a prefix
/// of one. Shared by `zoe <target>` and `zoe inspect <target>`.
fn resolve_target(arg: String) -> Result<Target> {
    let path = PathBuf::from(&arg);
    if path.is_file() {
        return Ok(Target::Path(path));
    }
    if path.is_dir() {
        return Ok(Target::Here(path));
    }
    if path.components().count() > 1 || path.extension().is_some() {
        bail!("not found: {}", path.display());
    }
    Ok(Target::Id(arg))
}

#[tokio::main]
async fn main() -> Result<()> {
    // Answer and exit before the TUI touches the terminal, so this works over a
    // pipe — assets/build.sh asks for it and has no tty to spare. The tape's
    // Sleep has to be at least this long or the recording cuts mid-gesture, and
    // that number used to be copied into the tape by hand.
    if std::env::var("ZOETROPE_DEMO").as_deref() == Ok("duration") {
        println!("{:.2}", zoetrope::autopilot::tour_secs());
        return Ok(());
    }

    let cli = parse_cli(std::env::args())?;
    match cli {
        Cli::Inspect {
            target,
            provider,
            opencode,
        } => {
            if opencode || opencode::db::is_opencode_target(PathBuf::from(&target).as_path()) {
                run_inspect_opencode(PathBuf::from(target)).await
            } else {
                run_inspect(target, provider).await
            }
        }
        Cli::Workflow {
            bead,
            record,
            tracker,
            worktree,
            refresh_secs,
        } => run_workflow(bead, record, tracker, worktree, refresh_secs).await,
        other => run_tui(other).await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zoetrope::state::session::AgentStatus;

    fn cli(args: &[&str]) -> Result<Cli> {
        // parse_cli skips argv[0], so prepend a fake program name.
        let mut v = vec!["zoe".to_string()];
        v.extend(args.iter().map(|s| s.to_string()));
        parse_cli(v.into_iter())
    }

    #[test]
    fn bare_invocation_is_live_for_cwd() {
        match cli(&[]).unwrap() {
            Cli::View {
                target: None,
                follow: false,
                ..
            } => {}
            other => panic!("expected View{{target:None}}, got {other:?}"),
        }
    }

    #[test]
    fn positional_argument_is_the_target() {
        match cli(&["/tmp/foo"]).unwrap() {
            Cli::View {
                target: Some(p), ..
            } => assert_eq!(p, "/tmp/foo"),
            other => panic!("got {other:?}"),
        }
        // A session file, a directory or an id: told apart at run time.
        match cli(&["01a03eb1"]).unwrap() {
            Cli::View {
                target: Some(p), ..
            } => assert_eq!(p, "01a03eb1"),
            other => panic!("got {other:?}"),
        }
    }

    #[test]
    fn default_speed_and_no_follow() {
        match cli(&["s.jsonl"]).unwrap() {
            Cli::View {
                speed,
                follow,
                provider,
                ..
            } => {
                assert_eq!(speed, DEFAULT_REPLAY_SPEED);
                assert!(!follow);
                assert_eq!(provider, None);
            }
            other => panic!("got {other:?}"),
        }
    }

    #[test]
    fn speed_follow_and_provider_flags_in_any_order() {
        match cli(&["s.jsonl", "--speed", "4", "--follow", "--provider", "codex"]).unwrap() {
            Cli::View {
                target: Some(p),
                follow,
                speed,
                provider,
                ..
            } => {
                assert_eq!(p, "s.jsonl");
                assert_eq!(speed, 4.0);
                assert!(follow);
                assert_eq!(provider, Some(Provider::Codex));
            }
            other => panic!("got {other:?}"),
        }
        // Flags before the path, too.
        match cli(&["--provider", "Claude", "--speed", "2.5", "s.jsonl"]).unwrap() {
            Cli::View {
                target: Some(p),
                speed,
                provider,
                ..
            } => {
                assert_eq!(p, "s.jsonl");
                assert_eq!(speed, 2.5);
                assert_eq!(provider, Some(Provider::Claude));
            }
            other => panic!("got {other:?}"),
        }
    }

    #[test]
    fn rejects_bad_speed_and_unknown_provider() {
        assert!(cli(&["s.jsonl", "--speed", "nope"]).is_err());
        assert!(cli(&["s.jsonl", "--speed", "0"]).is_err());
        assert!(cli(&["s.jsonl", "--speed", "-3"]).is_err());
        assert!(cli(&["s.jsonl", "--speed"]).is_err());
        assert!(cli(&["s.jsonl", "--provider", "gemini"]).is_err());
        assert!(cli(&["s.jsonl", "--provider"]).is_err());
    }

    #[test]
    fn rejects_extra_positional_and_unknown_flags() {
        assert!(cli(&["a.jsonl", "b.jsonl"]).is_err());
        assert!(cli(&["--bogus"]).is_err());
    }

    #[test]
    fn inspect_takes_one_target_and_a_provider() {
        match cli(&["inspect", "s.jsonl"]).unwrap() {
            Cli::Inspect {
                target, provider, ..
            } => {
                assert_eq!(target, "s.jsonl");
                assert_eq!(provider, None);
            }
            other => panic!("got {other:?}"),
        }
        // An id resolves for inspect the way it does for the TUI.
        match cli(&["inspect", "01a03eb1"]).unwrap() {
            Cli::Inspect { target, .. } => assert_eq!(target, "01a03eb1"),
            other => panic!("got {other:?}"),
        }
        match cli(&["inspect", "--provider", "codex", "s.jsonl"]).unwrap() {
            Cli::Inspect { provider, .. } => assert_eq!(provider, Some(Provider::Codex)),
            other => panic!("got {other:?}"),
        }
        assert!(cli(&["inspect"]).is_err());
        assert!(cli(&["inspect", "a", "b"]).is_err());
    }

    #[test]
    fn workflow_scope_accepts_a_bead_record_and_external_tracker() {
        match cli(&[
            "workflow",
            "run-1",
            "--tracker",
            "/shared/beads",
            "--worktree",
            "/work/tree",
        ])
        .unwrap()
        {
            Cli::Workflow {
                bead,
                record,
                tracker,
                worktree,
                refresh_secs,
            } => {
                assert_eq!(bead.as_deref(), Some("run-1"));
                assert!(record.is_none());
                assert_eq!(
                    tracker.as_deref(),
                    Some(std::path::Path::new("/shared/beads"))
                );
                assert_eq!(
                    worktree.as_deref(),
                    Some(std::path::Path::new("/work/tree"))
                );
                assert_eq!(refresh_secs, DEFAULT_WORKFLOW_REFRESH_SECS);
            }
            other => panic!("got {other:?}"),
        }
        match cli(&["workflow", "--record", "run.json", "--refresh", "9"]).unwrap() {
            Cli::Workflow {
                bead,
                record,
                refresh_secs,
                ..
            } => {
                assert!(bead.is_none());
                assert_eq!(record.as_deref(), Some(std::path::Path::new("run.json")));
                assert_eq!(refresh_secs, 9);
            }
            other => panic!("got {other:?}"),
        }
        assert!(cli(&["workflow", "run-1", "--record", "run.json"]).is_err());
        assert!(cli(&["workflow", "--refresh", "nope"]).is_err());
    }

    #[test]
    fn opencode_options_survive_the_upstream_cli() {
        assert!(matches!(
            cli(&["--opencode"]).unwrap(),
            Cli::View {
                target: None,
                opencode: true,
                ..
            }
        ));
        assert!(matches!(
            cli(&["inspect", "--opencode", "ses_example"]).unwrap(),
            Cli::Inspect { target, opencode: true, .. } if target == "ses_example"
        ));
        assert!(matches!(
            cli(&["inspect", "--opencode"]).unwrap(),
            Cli::Inspect { target, opencode: true, .. } if target.is_empty()
        ));
    }

    #[test]
    fn a_missing_path_is_a_typo_and_a_bare_word_is_an_id() {
        assert!(resolve_target("./nope.jsonl".into()).is_err());
        assert!(resolve_target("nope.jsonl".into()).is_err());
        assert!(
            matches!(resolve_target("01a03eb1".into()), Ok(Target::Id(id)) if id == "01a03eb1")
        );
        assert!(matches!(resolve_target(".".into()), Ok(Target::Here(_))));
    }

    #[test]
    fn parse_session_fully_marks_quiet_main_idle() {
        // Inspect is a point-in-time view: a transcript whose last activity is
        // far in the past reports main as Idle (interactive agents never claim
        // completion — the format has no end marker to prove it).
        let dir = std::env::temp_dir().join(format!("zoetrope-fullparse-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let tmp = dir.join("77777777-7777-7777-7777-777777777777.jsonl");
        std::fs::write(
            &tmp,
            b"{\"type\":\"user\",\"uuid\":\"u\",\"parentUuid\":null,\"timestamp\":\"2026-06-05T13:51:00.000Z\",\"message\":{\"role\":\"user\",\"content\":\"hi\"}}\n",
        )
        .unwrap();

        let (model, _info) = parse_session_fully(&Target::Path(tmp.clone()), None).expect("parses");
        let main = model.agent(zoetrope::state::session::MAIN_ID).unwrap();
        assert_eq!(main.status, AgentStatus::Idle);
        // The root's name comes from the provider now, not the model.
        assert_eq!(main.agent_type.as_deref(), Some("claude"));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
