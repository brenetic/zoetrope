//! Reading the three sources: a workflow record, Beads, and Herdr.
//!
//! All external commands are read-only. `bd` runs with `--readonly`; Herdr and
//! `hc` are only asked to list or get. Nothing here writes a tracker, sends a
//! prompt, or opens a pane.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
#[cfg(unix)]
use std::os::unix::process::CommandExt;

use anyhow::{Context, Result};
use chrono::Utc;
use serde_json::Value;

use crate::opencode::db::{self as opencode_db, OpencodeDb};
use crate::provider::{self, Provider, ReadMode, Target};
use crate::state::session::{self, SessionModel};
use crate::workflow::model::*;

#[derive(Debug, Clone, Default)]
pub struct LoadOptions {
    pub record: Option<PathBuf>,
    pub bead: Option<String>,
    pub tracker: Option<PathBuf>,
    pub worktree: Option<PathBuf>,
}

/// Read every source once and assemble the snapshot. Safe to call from a
/// background thread; the view does exactly that on a timer.
pub fn load(options: &LoadOptions) -> Overview {
    let mut sources = Vec::new();
    let mut errors = Vec::new();

    let (mut terminals, mut terminal_sources) = load_terminals(&run);
    sources.append(&mut terminal_sources);

    let record = load_record(options, &mut sources, &mut errors);

    if let Some(record) = record {
        let mut activities = BTreeMap::new();
        let mut seen = BTreeSet::new();
        for stage in &record.stages {
            // A record may name only the terminal; its explicit label in Herdr
            // still supplies the session to read.
            let session = stage.session.clone().or_else(|| {
                terminals
                    .iter()
                    .find(|t| {
                        stage.terminal.as_deref().is_some_and(|value| {
                            t.address.as_deref() == Some(value) || t.pane.as_deref() == Some(value)
                        }) || stage
                            .pane
                            .as_deref()
                            .is_some_and(|value| t.pane.as_deref() == Some(value))
                    })
                    .and_then(|t| t.session.clone())
            });
            if let Some(session) = session
                && seen.insert(session.clone())
            {
                match load_activity(&session, stage.provider.as_deref()) {
                    Ok(activity) => {
                        activities.insert(session, activity);
                    }
                    Err(e) => errors.push(format!("session {session}: {e}")),
                }
            }
        }
        sources.push(session_source(&activities, record.stages.len()));
        let mut out = from_record(&record, &terminals, &activities, sources, errors);
        if let Some(tracker) = &options.tracker {
            out.tracker = Some(tracker.display().to_string());
        }
        if let Some(worktree) = &options.worktree {
            out.worktree = Some(worktree.display().to_string());
        }
        return out;
    }

    if let Some(root) = options.bead.as_deref() {
        let tracker = tracker_or_worktree(options);
        let (issues, note) = load_beads(&tracker, root, &run);
        sources.push(note);
        let worktree = options
            .worktree
            .as_ref()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|| tracker.display().to_string());
        let tracker_label = tracker.display().to_string();
        match issues {
            Ok(issues) => {
                // First pass discovers which sessions the run names; then read
                // those sessions once and assemble the final stages.
                let provisional = from_beads(
                    root,
                    &issues,
                    &terminals,
                    &BTreeMap::new(),
                    RunScope {
                        worktree: Some(worktree.clone()),
                        tracker: Some(tracker_label.clone()),
                    },
                    Vec::new(),
                    Vec::new(),
                );
                match provisional {
                    Ok(provisional) => {
                        let mut activities = BTreeMap::new();
                        let mut seen = BTreeSet::new();
                        for stage in &provisional.stages {
                            let ids = [
                                stage.session.as_deref(),
                                stage
                                    .association
                                    .terminal
                                    .as_ref()
                                    .and_then(|t| t.session.as_deref()),
                            ];
                            for id in ids.into_iter().flatten() {
                                if seen.insert(id.to_string()) {
                                    match load_activity(id, stage.provider.as_deref()) {
                                        Ok(activity) => {
                                            activities.insert(id.to_string(), activity);
                                        }
                                        Err(e) => errors.push(format!("session {id}: {e}")),
                                    }
                                }
                            }
                        }
                        sources.push(session_source(&activities, provisional.stages.len()));
                        match from_beads(
                            root,
                            &issues,
                            &terminals,
                            &activities,
                            RunScope {
                                worktree: Some(worktree),
                                tracker: Some(tracker_label),
                            },
                            sources.clone(),
                            errors.clone(),
                        ) {
                            Ok(out) => out,
                            Err(e) => {
                                let mut out = agent_overview(&terminals, sources, errors);
                                out.errors.push(e);
                                out
                            }
                        }
                    }
                    Err(e) => {
                        let mut out = agent_overview(&terminals, sources, errors);
                        out.errors.push(e);
                        out
                    }
                }
            }
            Err(e) => {
                errors.push(e);
                let mut out = agent_overview(&terminals, sources, errors);
                out.errors
                    .push("Beads workflow unavailable; showing agents only".to_string());
                out
            }
        }
    } else {
        // No workflow record and no run. Read the sessions the terminals name,
        // if any, but do not infer that they belong to one workflow.
        let mut activities = BTreeMap::new();
        let mut seen = BTreeSet::new();
        for terminal in &terminals {
            if let Some(id) = terminal.session.as_deref()
                && seen.insert(id.to_string())
            {
                match load_activity(id, terminal.agent.as_deref()) {
                    Ok(activity) => {
                        activities.insert(id.to_string(), activity);
                    }
                    Err(e) => errors.push(format!("session {id}: {e}")),
                }
            }
        }
        for terminal in &mut terminals {
            terminal.activity = terminal
                .session
                .as_ref()
                .and_then(|id| activities.get(id))
                .cloned();
        }
        sources.push(session_source(&activities, terminals.len()));
        agent_overview(&terminals, sources, errors)
    }
}

fn load_record(
    options: &LoadOptions,
    sources: &mut Vec<SourceNote>,
    errors: &mut Vec<String>,
) -> Option<WorkflowRecord> {
    let path = options
        .record
        .clone()
        .or_else(|| std::env::var_os("ZOE_WORKFLOW").map(PathBuf::from))?;
    match std::fs::read_to_string(&path) {
        Ok(text) => match serde_json::from_str::<WorkflowRecord>(&text) {
            Ok(record) => {
                sources.push(SourceNote {
                    name: "record".into(),
                    state: SourceState::Ok,
                    detail: format!("{} stages from {}", record.stages.len(), path.display()),
                });
                Some(record)
            }
            Err(e) => {
                errors.push(format!("workflow record {}: {e}", path.display()));
                sources.push(SourceNote {
                    name: "record".into(),
                    state: SourceState::Error,
                    detail: format!("{}: {e}", path.display()),
                });
                None
            }
        },
        Err(e) => {
            errors.push(format!("workflow record {}: {e}", path.display()));
            sources.push(SourceNote {
                name: "record".into(),
                state: SourceState::Missing,
                detail: format!("{}: {e}", path.display()),
            });
            None
        }
    }
}

fn tracker_or_worktree(options: &LoadOptions) -> PathBuf {
    options
        .tracker
        .clone()
        .or_else(|| options.worktree.clone())
        .or_else(|| std::env::current_dir().ok())
        .unwrap_or_else(|| PathBuf::from("."))
}

/// Longest wait for one external command. A healthy `bd export` or `hc ls`
/// returns in well under a second; five keeps a hung binary from stalling
/// the snapshot for longer than a key press feels broken.
pub(crate) const COMMAND_TIMEOUT: Duration = Duration::from_secs(5);

/// Distinguishes the temp files of concurrent commands in one process.
static OUTPUT_SEQ: AtomicUsize = AtomicUsize::new(0);

/// Run one read-only command and give up after `timeout`. No wait outlives
/// it: output goes to a file, not a pipe, so a descendant that keeps the
/// handle open cannot stall the read. On expiry the child and its process
/// group are killed and the child is reaped.
pub(crate) fn run(command: &mut Command, timeout: Duration) -> io::Result<Output> {
    #[cfg(unix)]
    command.process_group(0);
    let (out_path, out) = output_file()?;
    let (err_path, err) = output_file()?;
    let mut child = command
        .stdin(Stdio::null())
        .stdout(out)
        .stderr(err)
        .spawn()?;
    let deadline = Instant::now() + timeout;
    let status = loop {
        match child.try_wait()? {
            Some(status) => break status,
            None if Instant::now() < deadline => thread::sleep(Duration::from_millis(20)),
            None => {
                #[cfg(unix)]
                kill_group(&child);
                // Reap even when the kill failed because the child just exited.
                let _ = child.kill();
                child.wait()?;
                let _ = std::fs::remove_file(&out_path);
                let _ = std::fs::remove_file(&err_path);
                return Err(timed_out(timeout));
            }
        }
    };
    Ok(Output {
        status,
        stdout: drain(out_path),
        stderr: drain(err_path),
    })
}

fn timed_out(timeout: Duration) -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        format!("timed out after {}s", timeout.as_secs()),
    )
}

/// Output goes to a private temp file, never a pipe: a descendant that
/// inherits a pipe would hold its reader open past the deadline.
fn output_file() -> io::Result<(PathBuf, File)> {
    let path = std::env::temp_dir().join(format!(
        "zoe-{}-{}.tmp",
        std::process::id(),
        OUTPUT_SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true).truncate(true);
    #[cfg(unix)]
    options.mode(0o600);
    let file = options.open(&path)?;
    Ok((path, file))
}

fn drain(path: PathBuf) -> Vec<u8> {
    let mut buf = Vec::new();
    if let Ok(mut file) = File::open(&path) {
        let _ = file.read_to_end(&mut buf);
    }
    // shortcut: on Windows a live descendant keeps the file open, the remove
    // fails and one small file stays in the temp dir. Upgrade if that matters.
    let _ = std::fs::remove_file(&path);
    buf
}

/// Kill the process group the child leads, so a descendant it spawned goes
/// with it. shortcut: only Unix has this; on Windows just the direct child is
/// killed. Upgrade when a source is seen to spawn helpers that outlive it.
#[cfg(unix)]
fn kill_group(child: &Child) {
    // SAFETY: `process_group(0)` made the child a group leader, so its id
    // names a live process group, and this only queues a signal.
    unsafe {
        libc::kill(-(child.id() as libc::pid_t), libc::SIGKILL);
    }
}

fn load_beads(
    tracker: &Path,
    root: &str,
    run: &impl Fn(&mut Command, Duration) -> io::Result<Output>,
) -> (Result<Vec<BeadIssue>, String>, SourceNote) {
    // A tracker path is often the repository, but a caller may point at
    // `.beads` itself. `bd -C` wants the directory holding it (or a parent).
    let at = if tracker.file_name().is_some_and(|n| n == ".beads") {
        tracker.parent().unwrap_or(tracker)
    } else {
        tracker
    };
    let output = run(
        Command::new("bd")
            .arg("--readonly")
            .arg("-C")
            .arg(at)
            .arg("export"),
        COMMAND_TIMEOUT,
    );
    beads_result(output, at, root)
}

fn beads_result(
    output: io::Result<Output>,
    at: &Path,
    root: &str,
) -> (Result<Vec<BeadIssue>, String>, SourceNote) {
    match output {
        Ok(output) if output.status.success() => {
            let text = String::from_utf8_lossy(&output.stdout);
            match parse_bd_export(&text) {
                Ok(issues) => {
                    let found = issues.iter().filter(|i| i.id == root).count();
                    let detail = if found == 0 {
                        format!("{} issues, root {root:?} not found", issues.len())
                    } else {
                        format!("{} issues, root {root}", issues.len())
                    };
                    (
                        Ok(issues),
                        SourceNote {
                            name: "beads".into(),
                            state: SourceState::Ok,
                            detail,
                        },
                    )
                }
                Err(e) => (
                    Err(e.clone()),
                    SourceNote {
                        name: "beads".into(),
                        state: SourceState::Error,
                        detail: e,
                    },
                ),
            }
        }
        Ok(output) => {
            let err = String::from_utf8_lossy(&output.stderr).trim().to_string();
            let detail = if err.is_empty() {
                format!("bd export failed in {}", at.display())
            } else {
                err
            };
            (
                Err(detail.clone()),
                SourceNote {
                    name: "beads".into(),
                    state: SourceState::Error,
                    detail,
                },
            )
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let detail = "bd is not on PATH".to_string();
            (
                Err(detail.clone()),
                SourceNote {
                    name: "beads".into(),
                    state: SourceState::Missing,
                    detail,
                },
            )
        }
        Err(e) => {
            let detail = format!("bd: {e}");
            (
                Err(detail.clone()),
                SourceNote {
                    name: "beads".into(),
                    state: SourceState::Error,
                    detail,
                },
            )
        }
    }
}

/// `bd export` is JSONL, but accept a JSON array too so the same parser works
/// with `bd list --json` and fixtures.
pub fn parse_bd_export(text: &str) -> Result<Vec<BeadIssue>, String> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    if trimmed.starts_with('[') {
        return serde_json::from_str(trimmed).map_err(|e| e.to_string());
    }
    let mut out = Vec::new();
    for (n, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        out.push(serde_json::from_str(line).map_err(|e| format!("line {}: {e}", n + 1))?);
    }
    Ok(out)
}

fn load_terminals(
    run: &impl Fn(&mut Command, Duration) -> io::Result<Output>,
) -> (Vec<TerminalObs>, Vec<SourceNote>) {
    let mut notes = Vec::new();
    let mut merged: BTreeMap<String, TerminalObs> = BTreeMap::new();

    // Herdr app: it has spaces and tabs but no session id.
    match run(Command::new("herdr-app").arg("ls"), COMMAND_TIMEOUT) {
        Ok(output) if output.status.success() => {
            let text = String::from_utf8_lossy(&output.stdout);
            match parse_herdr_app(&text) {
                Ok(terminals) => {
                    let n = terminals.len();
                    for t in terminals {
                        merge_terminal(&mut merged, t);
                    }
                    notes.push(SourceNote {
                        name: "herdr-app".into(),
                        state: SourceState::Ok,
                        detail: format!("{n} terminals"),
                    });
                }
                Err(e) => notes.push(SourceNote {
                    name: "herdr-app".into(),
                    state: SourceState::Error,
                    detail: e,
                }),
            }
        }
        Ok(output) => {
            let err = String::from_utf8_lossy(&output.stderr).trim().to_string();
            notes.push(SourceNote {
                name: "herdr-app".into(),
                state: SourceState::Error,
                detail: if err.is_empty() {
                    "herdr-app ls failed".into()
                } else {
                    err
                },
            });
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => notes.push(SourceNote {
            name: "herdr-app".into(),
            state: SourceState::Missing,
            detail: "herdr-app is not on PATH".into(),
        }),
        Err(e) => notes.push(SourceNote {
            name: "herdr-app".into(),
            state: SourceState::Error,
            detail: format!("herdr-app: {e}"),
        }),
    }

    // One budget for `hc ls` and every `hc get`, so a hung `hc` stalls the
    // snapshot once rather than once per terminal.
    let deadline = Instant::now() + COMMAND_TIMEOUT;
    // Herdr Core: terminal labels and records carry the explicit session join.
    let mut addresses = Vec::new();
    match run(Command::new("hc").args(["ls", "--json"]), COMMAND_TIMEOUT) {
        Ok(output) if output.status.success() => {
            let text = String::from_utf8_lossy(&output.stdout);
            match parse_hc_ls(&text) {
                Ok(list) => {
                    addresses = list;
                    notes.push(SourceNote {
                        name: "hc".into(),
                        state: SourceState::Ok,
                        detail: format!("{} terminals", addresses.len()),
                    });
                }
                Err(e) => notes.push(SourceNote {
                    name: "hc".into(),
                    state: SourceState::Error,
                    detail: e,
                }),
            }
        }
        Ok(output) => {
            let err = String::from_utf8_lossy(&output.stderr).trim().to_string();
            notes.push(SourceNote {
                name: "hc".into(),
                state: SourceState::Error,
                detail: if err.is_empty() {
                    "hc ls failed".into()
                } else {
                    err
                },
            });
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => notes.push(SourceNote {
            name: "hc".into(),
            state: SourceState::Missing,
            detail: "hc is not on PATH".into(),
        }),
        Err(e) => notes.push(SourceNote {
            name: "hc".into(),
            state: SourceState::Error,
            detail: format!("hc: {e}"),
        }),
    }
    hc_gets(&addresses, deadline, run, &mut merged, &mut notes);

    // Herdr terminal client: pane ids and the integration-reported session.
    match run(
        Command::new("herdr").arg("pane").arg("list"),
        COMMAND_TIMEOUT,
    ) {
        Ok(output) if output.status.success() => {
            let text = String::from_utf8_lossy(&output.stdout);
            match parse_herdr_panes(&text) {
                Ok(panes) => {
                    let n = panes.len();
                    for t in panes {
                        merge_terminal(&mut merged, t);
                    }
                    notes.push(SourceNote {
                        name: "herdr".into(),
                        state: SourceState::Ok,
                        detail: format!("{n} panes"),
                    });
                }
                Err(e) => notes.push(SourceNote {
                    name: "herdr".into(),
                    state: SourceState::Error,
                    detail: e,
                }),
            }
        }
        Ok(output) => {
            let err = String::from_utf8_lossy(&output.stderr).trim().to_string();
            if !err.is_empty() {
                notes.push(SourceNote {
                    name: "herdr".into(),
                    state: SourceState::Error,
                    detail: err,
                });
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => notes.push(SourceNote {
            name: "herdr".into(),
            state: SourceState::Missing,
            detail: "herdr is not on PATH".into(),
        }),
        Err(e) => notes.push(SourceNote {
            name: "herdr".into(),
            state: SourceState::Error,
            detail: format!("herdr: {e}"),
        }),
    }

    (merged.into_values().collect(), notes)
}

/// `hc get` for every terminal, under the budget `hc ls` started.
fn hc_gets(
    addresses: &[String],
    deadline: Instant,
    run: &impl Fn(&mut Command, Duration) -> io::Result<Output>,
    merged: &mut BTreeMap<String, TerminalObs>,
    notes: &mut Vec<SourceNote>,
) {
    for address in addresses {
        let left = deadline.saturating_duration_since(Instant::now());
        let output = if left.is_zero() {
            Err(timed_out(COMMAND_TIMEOUT))
        } else {
            run(Command::new("hc").args(["get", address, "--json"]), left)
        };
        match output {
            Ok(output) if output.status.success() => {
                let text = String::from_utf8_lossy(&output.stdout);
                if let Ok(terminal) = parse_hc_get(address, &text) {
                    merge_terminal(merged, terminal);
                }
            }
            // A terminal can disappear between list and get; that is stale,
            // not an error worth covering the whole view.
            Ok(_) => {}
            Err(e) => {
                notes.push(SourceNote {
                    name: "hc".into(),
                    state: SourceState::Error,
                    detail: format!("hc get {address}: {e}"),
                });
                // Nothing else can run under this budget.
                if e.kind() == io::ErrorKind::TimedOut {
                    break;
                }
            }
        }
    }
}

fn merge_terminal(into: &mut BTreeMap<String, TerminalObs>, t: TerminalObs) {
    let key = t
        .address
        .clone()
        .map(|a| format!("address:{a}"))
        .or_else(|| t.pane.clone().map(|p| format!("pane:{p}")))
        .or_else(|| t.session.clone().map(|s| format!("session:{s}")))
        .unwrap_or_else(|| "unknown".to_string());
    let entry = into.entry(key).or_default();
    if entry.address.is_none() {
        entry.address = t.address;
    }
    if entry.pane.is_none() {
        entry.pane = t.pane;
    }
    if t.session.is_some() {
        entry.session = t.session;
    }
    if t.agent.is_some() {
        entry.agent = t.agent;
    }
    if t.status.is_some() {
        entry.status = t.status;
    }
    if t.title.is_some() {
        entry.title = t.title;
    }
    if t.cwd.is_some() {
        entry.cwd = t.cwd;
    }
    if t.place.is_some() {
        entry.place = t.place;
    }
    for (k, v) in t.labels {
        entry.labels.insert(k, v);
    }
    // The desktop app is the best focus target: it knows the terminal by the
    // same address Core prints. A Herdr pane is next. Core alone cannot focus
    // from this view.
    if source_rank(t.source) >= source_rank(entry.source) {
        entry.source = t.source;
    }
}

fn source_rank(source: TerminalSource) -> u8 {
    match source {
        TerminalSource::Core => 0,
        TerminalSource::Pane => 1,
        TerminalSource::App => 2,
    }
}

pub fn parse_hc_ls(text: &str) -> Result<Vec<String>, String> {
    let value: Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
    let terminals = value
        .get("terminals")
        .and_then(Value::as_array)
        .ok_or_else(|| "hc ls: no terminals array".to_string())?;
    Ok(terminals
        .iter()
        .filter_map(|t| t.get("address").and_then(Value::as_str).map(str::to_string))
        .collect())
}

pub fn parse_hc_get(address: &str, text: &str) -> Result<TerminalObs, String> {
    let value: Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
    let obj = value.as_object().ok_or("hc get: not an object")?;
    if obj.contains_key("error") {
        return Err("hc get: terminal unavailable".to_string());
    }
    let mut labels = BTreeMap::new();
    if let Some(map) = obj.get("labels").and_then(Value::as_object) {
        for (k, v) in map {
            if let Some(v) = v.as_str() {
                labels.insert(k.clone(), v.to_string());
            }
        }
    }
    let status = obj.get("status");
    let session = labels
        .get("agent_session")
        .cloned()
        .or_else(|| {
            labels
                .iter()
                .find(|(k, _)| k.ends_with(".session") || k.ends_with(".session_id"))
                .map(|(_, v)| v.clone())
        })
        .or_else(|| {
            // hc records are keyed by the session ids the program reported.
            let keys: Vec<&String> = obj
                .get("records")
                .and_then(Value::as_object)
                .map(|m| m.keys().collect())
                .unwrap_or_default();
            (keys.len() == 1).then(|| keys[0].clone())
        });
    let place = labels.get("where").cloned().or_else(|| {
        let space = labels.get("herdr.space")?;
        let tab = labels.get("herdr.tab")?;
        Some(format!("{space} / {tab}"))
    });
    let foreground = obj.get("foreground");
    Ok(TerminalObs {
        source: TerminalSource::Core,
        address: Some(
            obj.get("address")
                .and_then(Value::as_str)
                .unwrap_or(address)
                .to_string(),
        ),
        pane: None,
        session,
        agent: status
            .and_then(|s| s.get("app"))
            .and_then(Value::as_str)
            .or_else(|| {
                foreground
                    .and_then(|f| f.get("name"))
                    .and_then(Value::as_str)
            })
            .map(str::to_string),
        status: status
            .and_then(|s| s.get("state"))
            .and_then(Value::as_str)
            .map(str::to_string),
        title: status
            .and_then(|s| s.get("title"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string),
        cwd: foreground
            .and_then(|f| f.get("cwd"))
            .and_then(Value::as_str)
            .or_else(|| obj.get("cwd").and_then(Value::as_str))
            .map(str::to_string),
        place,
        labels,
        activity: None,
    })
}

pub fn parse_herdr_app(text: &str) -> Result<Vec<TerminalObs>, String> {
    let value: Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
    let spaces = value
        .get("spaces")
        .and_then(Value::as_array)
        .ok_or_else(|| "herdr-app ls: no spaces array".to_string())?;
    let mut out = Vec::new();
    for space in spaces {
        let space_name = space.get("name").and_then(Value::as_str).unwrap_or("space");
        let cwd = space.get("folder").and_then(Value::as_str);
        let tabs = space.get("tabs").and_then(Value::as_array);
        for tab in tabs.into_iter().flatten() {
            let tab_name = tab.get("name").and_then(Value::as_str).unwrap_or("tab");
            let place = format!("{space_name} / {tab_name}");
            for t in tab
                .get("terminals")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                let address = t
                    .get("terminal")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                if address.is_none() {
                    continue;
                }
                out.push(TerminalObs {
                    source: TerminalSource::App,
                    address,
                    pane: t.get("pane").and_then(Value::as_str).map(str::to_string),
                    session: None,
                    agent: t.get("app").and_then(Value::as_str).map(str::to_string),
                    status: t.get("status").and_then(Value::as_str).map(str::to_string),
                    title: t
                        .get("name")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string),
                    cwd: cwd.map(str::to_string),
                    place: Some(place.clone()),
                    labels: BTreeMap::new(),
                    activity: None,
                });
            }
        }
    }
    Ok(out)
}

pub fn parse_herdr_panes(text: &str) -> Result<Vec<TerminalObs>, String> {
    let value: Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
    let panes = find_array(&value, &["panes", "result.panes", "result"])
        .ok_or_else(|| "herdr pane list: no panes array".to_string())?;
    Ok(panes
        .iter()
        .filter_map(|p| {
            let pane = p.get("pane_id").and_then(Value::as_str)?;
            let workspace = p
                .get("workspace_id")
                .and_then(Value::as_str)
                .unwrap_or("workspace");
            let tab = p.get("tab_id").and_then(Value::as_str).unwrap_or("tab");
            let agent_session = p.get("agent_session");
            Some(TerminalObs {
                source: TerminalSource::Pane,
                address: p
                    .get("terminal_id")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                pane: Some(pane.to_string()),
                session: agent_session
                    .and_then(|s| s.get("value"))
                    .and_then(Value::as_str)
                    .map(str::to_string),
                agent: agent_session
                    .and_then(|s| s.get("agent"))
                    .and_then(Value::as_str)
                    .or_else(|| p.get("agent").and_then(Value::as_str))
                    .map(str::to_string),
                status: p
                    .get("agent_status")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                title: p
                    .get("title")
                    .and_then(Value::as_str)
                    .or_else(|| p.get("terminal_title").and_then(Value::as_str))
                    .map(str::to_string),
                cwd: p.get("cwd").and_then(Value::as_str).map(str::to_string),
                place: Some(format!("{workspace} / {tab}")),
                labels: BTreeMap::new(),
                activity: None,
            })
        })
        .collect())
}

fn find_array<'a>(value: &'a Value, paths: &[&str]) -> Option<&'a Vec<Value>> {
    for path in paths {
        let mut cur = value;
        let mut ok = true;
        for part in path.split('.') {
            match cur.get(part) {
                Some(next) => cur = next,
                None => {
                    ok = false;
                    break;
                }
            }
        }
        if ok && let Some(array) = cur.as_array() {
            return Some(array);
        }
    }
    None
}

fn session_source(activities: &BTreeMap<String, Activity>, stages: usize) -> SourceNote {
    SourceNote {
        name: "sessions".into(),
        state: if activities.is_empty() {
            SourceState::Missing
        } else {
            SourceState::Ok
        },
        detail: if stages == 0 {
            "no sessions named".to_string()
        } else {
            format!("{} readable, {} stage(s)", activities.len(), stages)
        },
    }
}

/// Load one session and reduce it to its latest prompt, status and tool. This is
/// the only place the workflow view reads a transcript.
pub fn load_activity(session_id: &str, provider_hint: Option<&str>) -> Result<Activity> {
    if provider_hint.is_some_and(|p| p.eq_ignore_ascii_case("opencode"))
        || session_id.starts_with("ses_")
    {
        let db_path = opencode_db::default_data_dir()
            .map(|d| opencode_db::db_path(&d))
            .filter(|p| p.is_file())
            .context("no opencode.db found in the default data dir")?;
        let db = OpencodeDb::open(&db_path)?;
        let model = crate::opencode::build_model(&db, session_id)?
            .with_context(|| format!("opencode session not found: {session_id}"))?;
        return Ok(activity_from_model(&model, "opencode"));
    }

    let only = provider_hint.and_then(Provider::parse);
    let session = provider::open(&Target::Id(session_id.to_string()), only)
        .map_err(|e| anyhow::anyhow!(e.to_string()))?;
    let mut model = SessionModel::new(session.id.clone());
    for file in session.every_file() {
        let text = std::fs::read_to_string(&file.path)
            .with_context(|| format!("reading {}", file.path.display()))?;
        match file.read {
            ReadMode::Tail => {
                let mut stream = session.provider.stream_for(file);
                for statement in text.lines().filter_map(|line| stream.push(line)) {
                    for fact in &statement.facts {
                        model.apply_fact(fact);
                    }
                }
            }
            ReadMode::Whole => {
                if let Some(statement) = session.provider.sidecar(file, &text) {
                    for fact in &statement.facts {
                        model.apply_fact(fact);
                    }
                }
            }
        }
    }
    model.recompute_group_status();
    model.recompute_liveness(Some(Utc::now()));
    Ok(activity_from_model(&model, session.provider.name()))
}

fn activity_from_model(model: &SessionModel, provider: &str) -> Activity {
    let root = model
        .agent(session::MAIN_ID)
        .or_else(|| model.spawn_order().next().and_then(|id| model.agent(id)));
    let latest_prompt = model.prompts.back().map(|p| p.excerpt.clone());
    let latest_tool = model
        .spawn_order()
        .filter_map(|id| model.agent(id))
        .flat_map(|agent| agent.tool_calls())
        .max_by_key(|t| t.end_ts.or(t.ts));
    Activity {
        provider: Some(provider.to_string()),
        state: root.map(|a| a.status_word().to_string()),
        task: latest_prompt
            .or_else(|| root.and_then(|a| a.description.clone()))
            .map(|text| redact(&text)),
        tool: latest_tool.map(|t| t.name.clone()),
        tool_state: latest_tool.map(|t| match t.state {
            session::ToolState::Pending => "pending".to_string(),
            session::ToolState::Ok => "ok".to_string(),
            session::ToolState::Err => "error".to_string(),
        }),
        model: root.and_then(|a| a.model.clone()),
        updated_at: model.last_activity,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_external_tracker_wins_and_the_worktree_is_the_fallback() {
        let options = LoadOptions {
            tracker: Some(PathBuf::from("/shared/beads")),
            worktree: Some(PathBuf::from("/work/tree")),
            ..Default::default()
        };
        assert_eq!(
            tracker_or_worktree(&options),
            PathBuf::from("/shared/beads")
        );

        let options = LoadOptions {
            worktree: Some(PathBuf::from("/work/tree")),
            ..Default::default()
        };
        assert_eq!(tracker_or_worktree(&options), PathBuf::from("/work/tree"));
    }

    #[test]
    fn bd_export_jsonl_and_array_parse_the_same() {
        let line = r#"{"id":"a","title":"A","status":"open","dependencies":[{"issue_id":"a","depends_on_id":"b","type":"blocks"}]}"#;
        let from_lines = parse_bd_export(line).unwrap();
        let from_array = parse_bd_export(&format!("[{line}]")).unwrap();
        assert_eq!(from_lines.len(), 1);
        assert_eq!(from_array.len(), 1);
        assert_eq!(from_lines[0].dependencies[0].kind, "blocks");
    }

    #[test]
    fn hc_labels_and_records_supply_the_session_join() {
        let text = r#"{
            "address":"t7",
            "labels":{"agent_session":"ses_1","where":"space / 1"},
            "status":{"app":"opencode","state":"working","title":"work"},
            "foreground":{"cwd":"/repo","name":"node"},
            "records":{}
        }"#;
        let t = parse_hc_get("t7", text).unwrap();
        assert_eq!(t.session.as_deref(), Some("ses_1"));
        assert_eq!(t.place.as_deref(), Some("space / 1"));
        assert_eq!(t.agent.as_deref(), Some("opencode"));
        assert_eq!(t.status.as_deref(), Some("working"));
    }

    #[test]
    fn hc_single_record_is_a_fallback_session_id() {
        let text = r#"{
            "address":"t8",
            "labels":{},
            "status":{"app":"opencode","state":"idle"},
            "records":{"ses_abc":{"app":"opencode","state":"idle"}}
        }"#;
        let t = parse_hc_get("t8", text).unwrap();
        assert_eq!(t.session.as_deref(), Some("ses_abc"));
    }

    #[test]
    fn herdr_app_places_terminals_by_space_and_tab() {
        let text = r#"{
            "spaces":[{"name":"zoetrope","folder":"/repo","tabs":[
                {"name":"1","terminals":[{"terminal":"t7","pane":"p1","status":"working","app":"opencode"}]}
            ]}]
        }"#;
        let t = parse_herdr_app(text).unwrap();
        assert_eq!(t.len(), 1);
        assert_eq!(t[0].address.as_deref(), Some("t7"));
        assert_eq!(t[0].place.as_deref(), Some("zoetrope / 1"));
    }

    #[test]
    fn herdr_pane_list_accepts_the_cli_and_api_shapes() {
        let cli = r#"{"panes":[{"pane_id":"w1:p1","workspace_id":"w1","tab_id":"w1:t1","agent_status":"idle","agent_session":{"agent":"claude","value":"abc"},"terminal_id":"t7"}]}"#;
        let api = r#"{"result":{"panes":[{"pane_id":"w1:p1","workspace_id":"w1","tab_id":"w1:t1","agent_status":"idle","agent_session":{"agent":"claude","value":"abc"},"terminal_id":"t7"}]}}"#;
        assert_eq!(
            parse_herdr_panes(cli).unwrap(),
            parse_herdr_panes(api).unwrap()
        );
        let t = &parse_herdr_panes(cli).unwrap()[0];
        assert_eq!(t.session.as_deref(), Some("abc"));
        assert_eq!(t.pane.as_deref(), Some("w1:p1"));
    }

    /// The temp file a hung child in a test writes its pid to.
    fn pid_file(tag: &str) -> PathBuf {
        std::env::temp_dir().join(format!("zoe-{tag}-{}.pid", std::process::id()))
    }

    /// A command that hangs for about 30 s after writing its pid to `path`.
    #[cfg(unix)]
    fn hanging_command(path: &Path) -> Command {
        let script = format!("echo $$ > '{}'; exec sleep 30", path.display());
        let mut command = Command::new("sh");
        command.args(["-c", &script]);
        command
    }

    /// A command that hangs for about 30 s after writing its pid to `path`.
    #[cfg(windows)]
    fn hanging_command(path: &Path) -> Command {
        let script = format!(
            "[IO.File]::WriteAllText('{}', [string]$PID); Start-Sleep 30",
            path.display()
        );
        let mut command = Command::new("powershell");
        command.args(["-NoProfile", "-Command", &script]);
        command
    }

    #[cfg(unix)]
    fn pid_is_gone(pid: &str) -> bool {
        // `kill -0` still finds a zombie, so this proves the child was reaped.
        !Command::new("kill")
            .args(["-0", pid])
            .status()
            .is_ok_and(|status| status.success())
    }

    #[cfg(windows)]
    fn pid_is_gone(pid: &str) -> bool {
        Command::new("tasklist")
            .args(["/FI", &format!("PID eq {pid}"), "/NH"])
            .output()
            .is_ok_and(|output| String::from_utf8_lossy(&output.stdout).contains("No tasks"))
    }

    /// Waits briefly: a signalled process dies once it is scheduled.
    fn assert_gone(pid: &str, what: &str) {
        for _ in 0..200 {
            if pid_is_gone(pid) {
                return;
            }
            thread::sleep(Duration::from_millis(10));
        }
        panic!("{what} outlived the expired command");
    }

    fn reported_pid(path: &Path) -> String {
        let pid = std::fs::read_to_string(path)
            .expect("the child wrote its pid")
            .trim()
            .to_string();
        let _ = std::fs::remove_file(path);
        pid
    }

    #[test]
    fn a_hung_command_is_killed_and_reaped() {
        // Windows PowerShell takes longer to start, so it gets a longer limit.
        #[cfg(unix)]
        let timeout = Duration::from_secs(1);
        #[cfg(windows)]
        let timeout = Duration::from_secs(5);

        let path = pid_file("hang");
        let started = Instant::now();
        let err = run(&mut hanging_command(&path), timeout).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert!(started.elapsed() < timeout + Duration::from_secs(10));
        assert_gone(&reported_pid(&path), "the hung child");
    }

    #[cfg(unix)]
    #[test]
    fn a_descendant_goes_with_an_expired_child() {
        let path = pid_file("child");
        let script = format!("sleep 30 & echo $! > '{}'; exec sleep 30", path.display());
        let mut command = Command::new("sh");
        command.args(["-c", &script]);
        let err = run(&mut command, Duration::from_secs(1)).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert_gone(&reported_pid(&path), "the child's background process");
    }

    #[cfg(unix)]
    #[test]
    fn a_retained_output_handle_does_not_extend_the_wait() {
        let mut command = Command::new("sh");
        command.args(["-c", "sleep 3 & exit 0"]);
        let started = Instant::now();
        let output = run(&mut command, Duration::from_secs(2)).unwrap();
        assert!(output.status.success());
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[cfg(unix)]
    #[test]
    fn a_hung_command_reaches_the_view_as_a_source_error() {
        let hung = |_: &mut Command, limit: Duration| {
            let mut command = Command::new("sh");
            command.args(["-c", "sleep 30"]);
            run(&mut command, limit.min(Duration::from_secs(1)))
        };
        let (issues, note) = load_beads(Path::new("/repo"), "root", &hung);
        assert!(issues.is_err());
        assert_eq!(note.state, SourceState::Error);
        assert!(note.detail.contains("timed out"), "{}", note.detail);
    }

    fn successful_output(stdout: &[u8]) -> Output {
        Output {
            status: std::process::ExitStatus::default(),
            stdout: stdout.to_vec(),
            stderr: Vec::new(),
        }
    }

    #[test]
    fn a_timed_out_hc_get_is_a_source_error() {
        let gets = AtomicUsize::new(0);
        let run = |command: &mut Command, limit: Duration| match format!("{command:?}").as_str() {
            line if line.contains("\"get\"") => {
                gets.fetch_add(1, Ordering::SeqCst);
                Err(timed_out(limit))
            }
            line if line.starts_with("\"hc\"") => Ok(successful_output(
                br#"{"terminals":[{"address":"t1"},{"address":"t2"},{"address":"t3"}]}"#,
            )),
            _ => Err(io::Error::new(io::ErrorKind::NotFound, "not installed")),
        };
        let (_, notes) = load_terminals(&run);
        let error = notes
            .iter()
            .find(|note| note.state == SourceState::Error && note.detail.contains("timed out"))
            .unwrap_or_else(|| panic!("no timed out note in {notes:?}"));
        assert_eq!(error.name, "hc");
        assert!(error.detail.contains("hc get"), "{}", error.detail);
        // The first `hc get` used up the budget, so no second one was started.
        assert_eq!(gets.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn hc_gets_share_one_budget() {
        let gets = AtomicUsize::new(0);
        let run = |_: &mut Command, _: Duration| {
            gets.fetch_add(1, Ordering::SeqCst);
            thread::sleep(Duration::from_millis(30));
            Ok(successful_output(b"{}"))
        };
        let addresses: Vec<String> = (0..50).map(|n| format!("t{n}")).collect();
        let (mut merged, mut notes) = (BTreeMap::new(), Vec::new());
        hc_gets(
            &addresses,
            Instant::now() + Duration::from_millis(100),
            &run,
            &mut merged,
            &mut notes,
        );
        // Each get takes 30 ms, so a 100 ms budget stops them after a few.
        assert!(
            gets.load(Ordering::SeqCst) < 10,
            "{} gets ran",
            gets.load(Ordering::SeqCst)
        );
        assert!(
            notes
                .iter()
                .any(|note| note.state == SourceState::Error && note.detail.contains("timed out")),
            "{notes:?}"
        );
    }

    #[test]
    fn a_timed_out_bd_export_is_a_source_error() {
        let timed_out = Err(io::Error::new(io::ErrorKind::TimedOut, "timed out"));
        let (issues, note) = beads_result(timed_out, Path::new("/repo"), "root");
        assert!(issues.is_err());
        assert_eq!(note.state, SourceState::Error);
        assert!(note.detail.contains("timed out"), "{}", note.detail);
    }
}
