//! The workflow overview as data: stages, their explicit associations, and the
//! no-workflow agent groups. Everything here is pure, so the joining rules can
//! be tested without running Beads or Herdr.
//!
//! Workflow outcome and live activity are deliberately separate fields. A
//! terminal that is working says nothing about whether a stage passed.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use chrono::{DateTime, Utc};
use serde::Deserialize;

use super::lanes::LaneData;

/// Which overview the data supports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverviewMode {
    /// A workflow record or Beads run supplied stages and dependencies.
    Workflow,
    /// No workflow record was found: agents, grouped only by Herdr place.
    Agents,
}

/// One source that contributed to, or failed to contribute to, the overview.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceNote {
    pub name: String,
    pub state: SourceState,
    pub detail: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceState {
    Ok,
    Missing,
    Error,
}

/// The complete snapshot the view renders.
#[derive(Debug, Clone)]
pub struct Overview {
    pub mode: OverviewMode,
    pub title: String,
    pub run: Option<String>,
    pub worktree: Option<String>,
    pub tracker: Option<String>,
    pub stages: Vec<Stage>,
    pub groups: Vec<AgentGroup>,
    /// The events of every session the run names and the viewer could read,
    /// merged into one clock for the lanes layout. The lanes layout takes it
    /// when it loads the snapshot, so it is `None` after that.
    pub lanes: Option<LaneData>,
    pub sources: Vec<SourceNote>,
    pub errors: Vec<String>,
    pub loaded_at: DateTime<Utc>,
}

impl Overview {
    pub fn empty(mode: OverviewMode, title: impl Into<String>) -> Self {
        Overview {
            mode,
            title: title.into(),
            run: None,
            worktree: None,
            tracker: None,
            stages: Vec::new(),
            groups: Vec::new(),
            lanes: None,
            sources: Vec::new(),
            errors: Vec::new(),
            loaded_at: Utc::now(),
        }
    }
}

/// The non-Beads record a coordinator can publish. It intentionally mirrors the
/// fields Beads metadata already carries, so an orchestrator can move between
/// the two without relearning the join.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct WorkflowRecord {
    #[serde(default)]
    pub version: Option<u32>,
    #[serde(default)]
    pub run: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub worktree: Option<String>,
    #[serde(default)]
    pub tracker: Option<String>,
    #[serde(default)]
    pub stages: Vec<RecordStage>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct RecordStage {
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default, alias = "dependencies")]
    pub depends_on: Vec<String>,
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default)]
    pub process: Option<String>,
    #[serde(default)]
    pub provider: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub session: Option<String>,
    #[serde(default)]
    pub terminal: Option<String>,
    #[serde(default)]
    pub pane: Option<String>,
    #[serde(default)]
    pub task: Option<String>,
    #[serde(default)]
    pub reference: Option<String>,
    #[serde(default, deserialize_with = "string_or_list")]
    pub findings: Vec<String>,
    #[serde(default, deserialize_with = "string_or_list")]
    pub blockers: Vec<String>,
    #[serde(default)]
    pub started_at: Option<String>,
    #[serde(default)]
    pub ended_at: Option<String>,
    #[serde(default, deserialize_with = "deadline_text")]
    pub deadline: Option<String>,
}

/// One issue from `bd export`. Unknown fields are ignored so a forward-compatible
/// Beads release does not break the viewer.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct BeadIssue {
    pub id: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub notes: Option<String>,
    #[serde(default)]
    pub assignee: Option<String>,
    #[serde(default)]
    pub created_at: Option<String>,
    #[serde(default)]
    pub updated_at: Option<String>,
    #[serde(default)]
    pub closed_at: Option<String>,
    #[serde(default)]
    pub external_ref: Option<String>,
    #[serde(default)]
    pub dependencies: Vec<BeadDep>,
    #[serde(default, deserialize_with = "metadata_text")]
    pub metadata: BTreeMap<String, String>,
    #[serde(default)]
    pub labels: Vec<String>,
}

impl BeadIssue {
    pub fn meta(&self, key: &str) -> Option<&str> {
        self.metadata.get(key).map(String::as_str)
    }

    /// The tracker's own status is the recorded outcome. It is never inferred
    /// from a running terminal.
    pub fn outcome(&self) -> Option<&str> {
        self.status.as_deref()
    }
}

/// A recorded deadline seen from a moment: still ahead, or already passed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Deadline {
    /// The time left before it.
    Due(String),
    /// How long ago it passed.
    Passed(String),
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct BeadDep {
    #[serde(default)]
    pub issue_id: String,
    #[serde(default)]
    pub depends_on_id: String,
    #[serde(default, rename = "type")]
    pub kind: String,
}

/// One terminal observed through Herdr Core, the Herdr app, or the Herdr
/// terminal server. Only these fields are used; transcript and process output
/// are never copied into the overview.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TerminalObs {
    pub source: TerminalSource,
    pub address: Option<String>,
    pub pane: Option<String>,
    pub session: Option<String>,
    pub agent: Option<String>,
    pub status: Option<String>,
    pub title: Option<String>,
    pub cwd: Option<String>,
    pub place: Option<String>,
    pub labels: BTreeMap<String, String>,
    pub activity: Option<Activity>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum TerminalSource {
    #[default]
    Core,
    App,
    Pane,
}

impl TerminalSource {
    pub fn name(self) -> &'static str {
        match self {
            TerminalSource::Core => "hc",
            TerminalSource::App => "herdr-app",
            TerminalSource::Pane => "herdr",
        }
    }
}

/// A short projection of a Zoetrope session. It keeps the latest prompt, the
/// root agent's status and tool, and one [`AgentActivity`] per agent in the
/// session's tree, not the transcript.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Activity {
    pub provider: Option<String>,
    pub state: Option<String>,
    pub task: Option<String>,
    pub tool: Option<String>,
    pub tool_state: Option<String>,
    pub model: Option<String>,
    pub updated_at: Option<DateTime<Utc>>,
    /// Every agent of the session, in spawn order.
    pub agents: Vec<AgentActivity>,
}

/// One agent of a session's tree: the root, a subagent, or a workflow group
/// whose status rolls up from its children.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AgentActivity {
    /// Node id: `"main"`, an agent id, or a workflow id.
    pub id: String,
    /// Node id of the parent, when the session recorded one.
    pub parent: Option<String>,
    /// `agent`, `subagent` or `workflow`.
    pub kind: &'static str,
    /// What the provider called the agent, such as `general-purpose`.
    pub agent_type: Option<String>,
    /// One line of the agent's task, with credentials removed.
    pub description: Option<String>,
    /// `active`, `running`, `idle`, `done`, `failed` or `stopped`.
    pub status: &'static str,
    pub model: Option<String>,
    pub tool: Option<String>,
    /// `pending`, `ok` or `error`.
    pub tool_state: Option<&'static str>,
    pub tool_count: usize,
    pub output_tokens: u64,
    /// When the agent itself last produced a record.
    pub last_activity: Option<DateTime<Utc>>,
}

impl Activity {
    /// Every agent with its depth: a parent comes before its children, and
    /// siblings keep the session's spawn order. An agent whose parent is not
    /// in the tree is a root, and so is an agent that only reaches its parent
    /// through itself.
    pub fn agent_tree(&self) -> Vec<(&AgentActivity, usize)> {
        let ids: BTreeSet<&str> = self.agents.iter().map(|a| a.id.as_str()).collect();
        let mut children: BTreeMap<&str, Vec<&AgentActivity>> = BTreeMap::new();
        for agent in &self.agents {
            if let Some(parent) = agent.parent.as_deref().filter(|p| ids.contains(*p)) {
                children.entry(parent).or_default().push(agent);
            }
        }
        let mut out = Vec::with_capacity(self.agents.len());
        let mut seen = BTreeSet::new();
        for start in &self.agents {
            let mut stack = vec![(start, 0)];
            while let Some((agent, depth)) = stack.pop() {
                if !seen.insert(agent.id.as_str()) {
                    continue;
                }
                out.push((agent, depth));
                if let Some(siblings) = children.get(agent.id.as_str()) {
                    stack.extend(siblings.iter().rev().map(|child| (*child, depth + 1)));
                }
            }
        }
        out
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AssociationState {
    Linked,
    Missing,
    Stale,
    Conflict,
    Unsupported,
}

impl AssociationState {
    pub fn label(self) -> &'static str {
        match self {
            AssociationState::Linked => "linked",
            AssociationState::Missing => "missing",
            AssociationState::Stale => "stale",
            AssociationState::Conflict => "conflict",
            AssociationState::Unsupported => "unsupported",
        }
    }
}

#[derive(Debug, Clone)]
pub struct Association {
    pub state: AssociationState,
    pub terminal: Option<TerminalObs>,
    pub note: Option<String>,
}

impl Default for Association {
    fn default() -> Self {
        Association {
            state: AssociationState::Missing,
            terminal: None,
            note: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StageSource {
    Beads,
    Record,
}

#[derive(Debug, Clone)]
pub struct Stage {
    pub id: String,
    pub name: String,
    pub status: Option<String>,
    pub depends_on: Vec<String>,
    pub agent: Option<String>,
    pub process: Option<String>,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub session: Option<String>,
    pub terminal: Option<String>,
    pub pane: Option<String>,
    pub task: Option<String>,
    pub findings: Vec<String>,
    pub blockers: Vec<String>,
    pub reference: Option<String>,
    pub elapsed: Option<String>,
    /// When the record or tracker says the stage started.
    pub started_at: Option<DateTime<Utc>>,
    /// When a review of the stage is due, as the record or Beads states it.
    pub deadline: Option<DateTime<Utc>>,
    /// The dependencies the stage is still waiting on: each id and its
    /// recorded status. Only the blocking dependencies already on the stage.
    pub waiting_on: Vec<(String, Option<String>)>,
    pub association: Association,
    pub activity: Option<Activity>,
    pub source: StageSource,
    pub depth: usize,
}

impl Stage {
    /// The session whose activity this stage shows: only the one it explicitly
    /// names, or that its one matching terminal reports, and only when that
    /// session was read. A missing, stale or conflicting association names none,
    /// so it never borrows another stage's activity.
    pub fn activity_session(&self) -> Option<&str> {
        self.activity.as_ref()?;
        self.session.as_deref().or_else(|| {
            self.association
                .terminal
                .as_ref()
                .and_then(|terminal| terminal.session.as_deref())
        })
    }

    pub fn assigned(&self) -> Option<&str> {
        self.process.as_deref().or(self.agent.as_deref())
    }

    pub fn is_terminal(&self) -> bool {
        self.status.as_deref().is_some_and(|s| {
            matches!(
                s.to_ascii_lowercase().as_str(),
                "closed" | "done" | "passed"
            )
        })
    }
}

impl Stage {
    /// The deadline as it stands at `now`. `None` when none is recorded.
    pub fn deadline_in(&self, now: DateTime<Utc>) -> Option<Deadline> {
        let left = (self.deadline? - now).num_seconds();
        Some(if left > 0 {
            Deadline::Due(format_elapsed(left))
        } else {
            Deadline::Passed(format_elapsed(-left))
        })
    }
}

#[derive(Debug, Clone, Default)]
pub struct AgentGroup {
    pub place: String,
    pub terminals: Vec<TerminalObs>,
}

/// Build an overview from a coordinator's record. `activities` is keyed by the
/// session id the record names.
pub fn from_record(
    record: &WorkflowRecord,
    terminals: &[TerminalObs],
    activities: &BTreeMap<String, Activity>,
    sources: Vec<SourceNote>,
    errors: Vec<String>,
) -> Overview {
    let mut stages: Vec<Stage> = record
        .stages
        .iter()
        .map(|s| {
            let status = s.status.clone();
            let (started, ended) = (
                parse_time(s.started_at.as_deref()),
                parse_time(s.ended_at.as_deref()),
            );
            let elapsed = elapsed_between(
                started,
                ended.or_else(|| {
                    status.as_deref().and_then(|st| {
                        // A record that says done but gives no end time is measured to now.
                        matches!(
                            st.to_ascii_lowercase().as_str(),
                            "done" | "closed" | "passed"
                        )
                        .then(Utc::now)
                    })
                }),
            );
            Stage {
                id: s.id.clone(),
                name: s.name.clone().unwrap_or_else(|| s.id.clone()),
                status,
                depends_on: s.depends_on.clone(),
                agent: s.agent.clone(),
                process: s.process.clone(),
                provider: s.provider.clone(),
                model: s.model.clone(),
                session: s.session.clone(),
                terminal: s.terminal.clone(),
                pane: s.pane.clone(),
                task: s.task.as_deref().map(redact),
                findings: s.findings.iter().map(|f| redact(f)).collect(),
                blockers: s.blockers.iter().map(|b| redact(b)).collect(),
                reference: s.reference.clone(),
                elapsed,
                started_at: started,
                deadline: parse_time(s.deadline.as_deref()),
                waiting_on: Vec::new(),
                association: Association::default(),
                activity: None,
                source: StageSource::Record,
                depth: 0,
            }
        })
        .collect();

    attach_associations(&mut stages, terminals, activities);
    compute_waiting_on(&mut stages);
    compute_depths(&mut stages);

    Overview {
        mode: OverviewMode::Workflow,
        title: record
            .title
            .clone()
            .or_else(|| record.run.clone())
            .unwrap_or_else(|| "workflow".to_string()),
        run: record.run.clone(),
        worktree: record.worktree.clone(),
        tracker: record.tracker.clone(),
        stages,
        groups: Vec::new(),
        lanes: None,
        sources,
        errors,
        loaded_at: Utc::now(),
    }
}

#[derive(Debug, Clone, Default)]
pub struct RunScope {
    pub worktree: Option<String>,
    pub tracker: Option<String>,
}

/// Build one workflow run from the tracker's issues. `root` scopes the view to
/// one run: its parent-child descendants plus the blocking edges connected to
/// them. The tracker may live outside the target worktree.
pub fn from_beads(
    root: &str,
    issues: &[BeadIssue],
    terminals: &[TerminalObs],
    activities: &BTreeMap<String, Activity>,
    scope: RunScope,
    sources: Vec<SourceNote>,
    errors: Vec<String>,
) -> Result<Overview, String> {
    let by_id: BTreeMap<&str, &BeadIssue> = issues.iter().map(|i| (i.id.as_str(), i)).collect();
    let root_issue = by_id
        .get(root)
        .ok_or_else(|| format!("workflow root {root:?} is not in the tracker export"))?;

    let included = scope_run(root, issues);
    let mut stages = Vec::new();

    let mut ids: Vec<&String> = included.iter().collect();
    ids.sort();
    for id in ids {
        let Some(issue) = by_id.get(id.as_str()) else {
            continue;
        };
        let depends_on = issue
            .dependencies
            .iter()
            .filter(|d| included.contains(&d.depends_on_id) && is_blocking(&d.kind))
            .map(|d| d.depends_on_id.clone())
            .collect::<Vec<_>>();

        // Beady-eye's explicit join contract, unchanged: the bead names the
        // session and the pane, and the pane names the session back.
        let (terminal, pane) = match issue.meta("agent_pane").map(split_pane) {
            Some((TerminalKind::Terminal, value)) => (Some(value.to_string()), None),
            Some((TerminalKind::Pane, value)) => (None, Some(value.to_string())),
            None => (
                issue.meta("herdr_terminal").map(str::to_string),
                issue.meta("herdr_pane").map(str::to_string),
            ),
        };

        let start = parse_time(issue.created_at.as_deref());
        let end = parse_time(issue.closed_at.as_deref()).or_else(|| {
            matches!(
                issue
                    .status
                    .as_deref()
                    .map(str::to_ascii_lowercase)
                    .as_deref(),
                Some("closed") | Some("done")
            )
            .then(Utc::now)
        });
        let elapsed = elapsed_between(start, end);
        let mut findings: Vec<String> = meta_list(issue, "findings")
            .into_iter()
            .chain(meta_list(issue, "review_findings"))
            .map(|f| redact(&f))
            .collect();
        if let Some(notes) = issue.notes.as_deref().filter(|n| !n.trim().is_empty()) {
            findings.push(redact(&first_line(notes)));
        }
        let blockers: Vec<String> = meta_list(issue, "blockers")
            .into_iter()
            .chain(meta_list(issue, "blocked"))
            .map(|b| redact(&b))
            .collect();

        stages.push(Stage {
            id: issue.id.clone(),
            name: issue.title.clone(),
            status: issue.outcome().map(str::to_string),
            depends_on,
            agent: issue
                .meta("agent")
                .or_else(|| issue.meta("agent_name"))
                .or(issue.assignee.as_deref())
                .map(str::to_string),
            process: issue.meta("process").map(str::to_string),
            provider: issue
                .meta("agent_provider")
                .or_else(|| issue.meta("provider"))
                .map(str::to_string),
            model: issue
                .meta("agent_model")
                .or_else(|| issue.meta("model"))
                .map(str::to_string),
            session: issue.meta("agent_session").map(str::to_string),
            terminal,
            pane,
            task: issue
                .meta("task")
                .or_else(|| issue.meta("current_task"))
                .map(str::to_string)
                .or_else(|| issue.meta("stage").map(str::to_string)),
            findings,
            blockers,
            reference: issue.external_ref.clone(),
            elapsed,
            started_at: start,
            deadline: parse_time(issue.meta("deadline")),
            waiting_on: Vec::new(),
            association: Association::default(),
            activity: None,
            source: StageSource::Beads,
            depth: 0,
        });
    }

    attach_associations(&mut stages, terminals, activities);
    compute_waiting_on(&mut stages);
    compute_depths(&mut stages);

    Ok(Overview {
        mode: OverviewMode::Workflow,
        title: root_issue.title.clone(),
        run: Some(root_issue.id.clone()),
        worktree: scope.worktree,
        tracker: scope.tracker,
        stages,
        groups: Vec::new(),
        lanes: None,
        sources,
        errors,
        loaded_at: Utc::now(),
    })
}

/// No workflow: show what Herdr has, grouped by its own place names, and claim
/// no dependencies.
pub fn agent_overview(
    terminals: &[TerminalObs],
    sources: Vec<SourceNote>,
    errors: Vec<String>,
) -> Overview {
    let groups = group_terminals(terminals);
    Overview {
        mode: OverviewMode::Agents,
        title: "agents".to_string(),
        run: None,
        worktree: None,
        tracker: None,
        stages: Vec::new(),
        groups,
        lanes: None,
        sources,
        errors,
        loaded_at: Utc::now(),
    }
}

fn group_terminals(terminals: &[TerminalObs]) -> Vec<AgentGroup> {
    let mut map: BTreeMap<String, Vec<TerminalObs>> = BTreeMap::new();
    for t in terminals {
        let place = t
            .place
            .clone()
            .or_else(|| t.cwd.clone())
            .unwrap_or_else(|| "unassigned".to_string());
        map.entry(place).or_default().push(t.clone());
    }
    map.into_iter()
        .map(|(place, mut terminals)| {
            terminals.sort_by(|a, b| a.address.cmp(&b.address).then_with(|| a.pane.cmp(&b.pane)));
            AgentGroup { place, terminals }
        })
        .collect()
}

fn attach_associations(
    stages: &mut [Stage],
    terminals: &[TerminalObs],
    activities: &BTreeMap<String, Activity>,
) {
    let mut matches: Vec<Vec<usize>> = Vec::with_capacity(stages.len());
    let mut mismatch: Vec<Option<String>> = vec![None; stages.len()];

    for (i, stage) in stages.iter().enumerate() {
        let mut found = Vec::new();
        for (j, t) in terminals.iter().enumerate() {
            let session_match = stage
                .session
                .as_deref()
                .is_some_and(|s| t.session.as_deref() == Some(s));
            let address_match = stage
                .terminal
                .as_deref()
                .is_some_and(|s| t.address.as_deref() == Some(s));
            let pane_match = stage
                .pane
                .as_deref()
                .is_some_and(|s| t.pane.as_deref() == Some(s))
                || stage
                    .terminal
                    .as_deref()
                    .is_some_and(|s| t.pane.as_deref() == Some(s));

            if (address_match || pane_match)
                && let (Some(named), Some(seen)) = (stage.session.as_deref(), t.session.as_deref())
                && named != seen
            {
                mismatch[i] = Some(format!(
                    "{} reports session {seen}, stage names {named}",
                    t.address
                        .clone()
                        .or_else(|| t.pane.clone())
                        .unwrap_or_else(|| "terminal".into())
                ));
                continue;
            }
            if session_match || address_match || pane_match {
                found.push(j);
            }
        }
        found.sort_unstable();
        found.dedup();
        matches.push(found);
    }

    // A terminal or session claimed by more than one stage is a conflict for all
    // claimants, matching Beady-eye's join rule. No activity is borrowed.
    let mut claims: BTreeMap<String, BTreeSet<usize>> = BTreeMap::new();
    for (i, stage) in stages.iter().enumerate() {
        for key in stage_keys(stage) {
            claims.entry(key).or_default().insert(i);
        }
        for &j in &matches[i] {
            if let Some(key) = terminal_key(&terminals[j]) {
                claims.entry(key).or_default().insert(i);
            }
        }
    }
    let conflicted: BTreeSet<usize> = claims
        .values()
        .filter(|owners| owners.len() > 1)
        .flat_map(|owners| owners.iter().copied())
        .collect();

    for (i, stage) in stages.iter_mut().enumerate() {
        stage.activity = None;
        if conflicted.contains(&i) {
            stage.association = Association {
                state: AssociationState::Conflict,
                terminal: None,
                note: Some("more than one stage claims this terminal or session".to_string()),
            };
            continue;
        }
        if let Some(note) = mismatch[i].take() {
            stage.association = Association {
                state: AssociationState::Conflict,
                terminal: None,
                note: Some(note),
            };
            continue;
        }

        match matches[i].as_slice() {
            [j] => {
                let terminal = terminals[*j].clone();
                let activity = stage
                    .session
                    .as_ref()
                    .and_then(|s| activities.get(s))
                    .or_else(|| terminal.session.as_ref().and_then(|s| activities.get(s)))
                    .cloned();
                stage.activity = activity.clone();
                if let Some(a) = activity {
                    stage.provider = stage.provider.clone().or(a.provider);
                    stage.model = stage.model.clone().or(a.model);
                }
                stage.association = Association {
                    state: AssociationState::Linked,
                    terminal: Some(terminal),
                    note: None,
                };
            }
            [] => {
                if let Some(session) = stage.session.as_ref() {
                    let activity = activities.get(session).cloned();
                    if activity.is_some() {
                        stage.activity = activity;
                        stage.association = Association {
                            state: AssociationState::Stale,
                            terminal: None,
                            note: Some("session found, but no matching Herdr terminal".to_string()),
                        };
                    } else {
                        stage.association = Association {
                            state: AssociationState::Stale,
                            terminal: None,
                            note: Some(
                                "session or terminal recorded, but neither is present now"
                                    .to_string(),
                            ),
                        };
                    }
                } else if stage.terminal.is_some() || stage.pane.is_some() {
                    stage.association = Association {
                        state: AssociationState::Stale,
                        terminal: None,
                        note: Some("recorded terminal is not present now".to_string()),
                    };
                } else if stage.process.is_some() {
                    stage.association = Association {
                        state: AssociationState::Unsupported,
                        terminal: None,
                        note: Some("a process, not a Zoetrope agent session".to_string()),
                    };
                } else {
                    stage.association = Association::default();
                }
            }
            _ => {
                stage.association = Association {
                    state: AssociationState::Conflict,
                    terminal: None,
                    note: Some("association matches more than one terminal".to_string()),
                };
            }
        }
    }
}

fn stage_keys(stage: &Stage) -> Vec<String> {
    let mut keys = Vec::new();
    if let Some(s) = &stage.session {
        keys.push(format!("session:{s}"));
    }
    if let Some(t) = &stage.terminal {
        keys.push(format!("terminal:{t}"));
    }
    if let Some(p) = &stage.pane {
        keys.push(format!("pane:{p}"));
    }
    keys
}

fn terminal_key(t: &TerminalObs) -> Option<String> {
    t.address
        .as_deref()
        .map(|s| format!("terminal:{s}"))
        .or_else(|| t.pane.as_deref().map(|s| format!("pane:{s}")))
        .or_else(|| t.session.as_deref().map(|s| format!("session:{s}")))
}

fn scope_run(root: &str, issues: &[BeadIssue]) -> BTreeSet<String> {
    let by_id: BTreeMap<&str, &BeadIssue> = issues.iter().map(|i| (i.id.as_str(), i)).collect();
    let mut included = BTreeSet::from([root.to_string()]);
    let mut core = BTreeSet::from([root.to_string()]);
    let mut queue = VecDeque::from([root.to_string()]);

    // Parent-child descendants are the run's stages.
    while let Some(parent) = queue.pop_front() {
        for issue in issues {
            let is_child = issue
                .dependencies
                .iter()
                .any(|d| d.kind == "parent-child" && d.depends_on_id == parent);
            if is_child && included.insert(issue.id.clone()) {
                core.insert(issue.id.clone());
                queue.push_back(issue.id.clone());
            }
        }
    }

    // Upstream blockers are part of the run. They are not seeds for the
    // downstream walk: another task waiting on the same shared blocker is not
    // this run.
    let mut queue: VecDeque<String> = core.iter().cloned().collect();
    while let Some(id) = queue.pop_front() {
        let Some(issue) = by_id.get(id.as_str()) else {
            continue;
        };
        for dep in &issue.dependencies {
            if is_blocking(&dep.kind) && included.insert(dep.depends_on_id.clone()) {
                queue.push_back(dep.depends_on_id.clone());
            }
        }
    }

    // Downstream dependents of the run's own stages let a root name any stage,
    // not only the epic at the top.
    let mut queue: VecDeque<String> = core.iter().cloned().collect();
    while let Some(id) = queue.pop_front() {
        for other in issues {
            if other
                .dependencies
                .iter()
                .any(|d| d.depends_on_id == id && is_blocking(&d.kind))
                && included.insert(other.id.clone())
            {
                queue.push_back(other.id.clone());
            }
        }
    }
    included
}

fn is_blocking(kind: &str) -> bool {
    matches!(kind, "blocks" | "depends-on" | "blocked-by" | "waits-for")
}

fn compute_depths(stages: &mut [Stage]) {
    let index: BTreeMap<String, usize> = stages
        .iter()
        .enumerate()
        .map(|(i, s)| (s.id.clone(), i))
        .collect();
    let mut depths = vec![0usize; stages.len()];
    let mut visiting = vec![false; stages.len()];
    for i in 0..stages.len() {
        depth_of(i, stages, &index, &mut depths, &mut visiting);
    }
    for (stage, depth) in stages.iter_mut().zip(depths) {
        stage.depth = depth;
    }
    // Stable: parallel stages keep the order the record or tracker gave them.
    stages.sort_by_key(|s| s.depth);
}

fn depth_of(
    i: usize,
    stages: &[Stage],
    index: &BTreeMap<String, usize>,
    depths: &mut [usize],
    visiting: &mut [bool],
) -> usize {
    if depths[i] > 0 || visiting[i] {
        return depths[i];
    }
    visiting[i] = true;
    let mut depth = 0;
    for dep in &stages[i].depends_on {
        if let Some(&j) = index.get(dep)
            && j != i
        {
            depth = depth.max(depth_of(j, stages, index, depths, visiting) + 1);
        }
    }
    visiting[i] = false;
    depths[i] = depth;
    depth
}

fn is_closed(status: Option<&str>) -> bool {
    status.is_some_and(|s| {
        matches!(
            s.to_ascii_lowercase().as_str(),
            "closed" | "done" | "passed"
        )
    })
}

/// Name what each stage is still waiting on: its own blocking dependencies
/// that are not closed. Nothing else is read as a blocker, and a stage that is
/// itself finished waits on nothing.
fn compute_waiting_on(stages: &mut [Stage]) {
    let statuses: BTreeMap<&str, Option<&str>> = stages
        .iter()
        .map(|s| (s.id.as_str(), s.status.as_deref()))
        .collect();
    let waiting: Vec<Vec<(String, Option<String>)>> = stages
        .iter()
        .map(|stage| {
            let mut waiting: Vec<(String, Option<String>)> = Vec::new();
            if stage.is_terminal() {
                return waiting;
            }
            for id in &stage.depends_on {
                let status = statuses.get(id.as_str()).copied().flatten();
                if is_closed(status) || waiting.iter().any(|w| &w.0 == id) {
                    continue;
                }
                waiting.push((id.clone(), status.map(str::to_string)));
            }
            waiting
        })
        .collect();
    for (stage, waiting) in stages.iter_mut().zip(waiting) {
        stage.waiting_on = waiting;
    }
}

/// Start, end and deadline times are RFC 3339, as Beads and the record write
/// them. Anything else is left unread, never guessed.
fn parse_time(value: Option<&str>) -> Option<DateTime<Utc>> {
    value
        .and_then(|v| DateTime::parse_from_rfc3339(v).ok())
        .map(|t| t.with_timezone(&Utc))
}

fn elapsed_between(start: Option<DateTime<Utc>>, end: Option<DateTime<Utc>>) -> Option<String> {
    let start = start?;
    let end = end.unwrap_or_else(Utc::now);
    let secs = (end - start).num_seconds().max(0);
    Some(format_elapsed(secs))
}

pub fn format_elapsed(secs: i64) -> String {
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3600 {
        format!("{}m {}s", secs / 60, secs % 60)
    } else if secs < 86_400 {
        format!("{}h {}m", secs / 3600, (secs % 3600) / 60)
    } else {
        format!("{}d {}h", secs / 86_400, (secs % 86_400) / 3600)
    }
}

pub(crate) fn first_line(text: &str) -> String {
    text.lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("")
        .chars()
        .take(160)
        .collect()
}

/// Keep credentials out of one-line summaries. This is deliberately simple: it
/// catches the common token shapes and key=value pairs, and leaves prose alone.
pub fn redact(text: &str) -> String {
    let mut out = Vec::new();
    let mut redact_next = false;
    for word in text.split_whitespace() {
        let bare = word.trim_matches(|c: char| {
            matches!(
                c,
                ',' | ';' | ':' | '"' | '\'' | '(' | ')' | '[' | ']' | '{' | '}'
            )
        });
        let lower = bare.to_ascii_lowercase();
        let secret = redact_next
            || bare.starts_with("sk-")
            || bare.starts_with("ghp_")
            || bare.starts_with("gho_")
            || bare.starts_with("ghs_")
            || bare.starts_with("github_pat_")
            || bare.starts_with("xoxb-")
            || bare.starts_with("xoxp-")
            || bare.starts_with("AKIA")
            || lower.contains("api_key=")
            || lower.contains("apikey=")
            || lower.contains("token=")
            || lower.contains("secret=")
            || lower.contains("password=")
            || lower == "bearer";
        redact_next = lower == "bearer";
        out.push(if secret { "[redacted]" } else { word });
    }
    out.join(" ")
}

fn meta_list(issue: &BeadIssue, key: &str) -> Vec<String> {
    issue.meta(key).map(split_list).unwrap_or_default()
}

fn split_list(value: &str) -> Vec<String> {
    let trimmed = value.trim();
    if let Ok(items) = serde_json::from_str::<Vec<serde_json::Value>>(trimmed) {
        return items
            .into_iter()
            .map(|v| match v {
                serde_json::Value::String(s) => s,
                other => other.to_string(),
            })
            .filter(|s| !s.trim().is_empty())
            .collect();
    }
    trimmed
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(|l| l.trim_start_matches(['-', '*', ' ']).to_string())
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TerminalKind {
    Terminal,
    Pane,
}

/// `agent_pane` holds either an `hc` address (`t7`, `vps/t7`) or a Herdr pane id
/// (`w1:p1`). A colon is the distinguishing feature; no address contains one.
fn split_pane(value: &str) -> (TerminalKind, &str) {
    if value.contains(':') {
        (TerminalKind::Pane, value)
    } else {
        (TerminalKind::Terminal, value)
    }
}

fn string_or_list<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::Error;
    let value = serde_json::Value::deserialize(deserializer)?;
    match value {
        serde_json::Value::Null => Ok(Vec::new()),
        serde_json::Value::String(s) => Ok(split_list(&s)),
        serde_json::Value::Array(items) => Ok(items
            .into_iter()
            .map(|v| match v {
                serde_json::Value::String(s) => s,
                other => other.to_string(),
            })
            .filter(|s| !s.trim().is_empty())
            .collect()),
        other => Err(D::Error::custom(format!(
            "expected a string or list, got {other}"
        ))),
    }
}

/// A record's `deadline` is text. A value of another kind is left unread
/// rather than failing the whole record.
fn deadline_text<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(match serde_json::Value::deserialize(deserializer)? {
        serde_json::Value::String(s) => Some(s),
        _ => None,
    })
}

/// Beads writes metadata as an object, or as a string that spells one. Values
/// are flattened to the text bd prints; the viewer never interprets them.
fn metadata_text<'de, D>(deserializer: D) -> Result<BTreeMap<String, String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = serde_json::Value::deserialize(deserializer)?;
    Ok(flatten_metadata(&value))
}

fn flatten_metadata(value: &serde_json::Value) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    let object = match value {
        serde_json::Value::Object(map) => Some(map.clone()),
        serde_json::Value::String(text) => serde_json::from_str::<serde_json::Value>(text)
            .ok()
            .and_then(|v| v.as_object().cloned()),
        _ => None,
    };
    if let Some(map) = object {
        for (k, v) in map {
            let text = match v {
                serde_json::Value::String(s) => s,
                serde_json::Value::Null => continue,
                other => other.to_string(),
            };
            out.insert(k, text);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn terminal(address: &str, session: &str, place: &str) -> TerminalObs {
        TerminalObs {
            source: TerminalSource::Core,
            address: Some(address.to_string()),
            session: Some(session.to_string()),
            agent: Some("opencode".to_string()),
            status: Some("working".to_string()),
            place: Some(place.to_string()),
            ..Default::default()
        }
    }

    fn activity(task: &str, tool: &str) -> Activity {
        Activity {
            provider: Some("opencode".to_string()),
            state: Some("running".to_string()),
            task: Some(task.to_string()),
            tool: Some(tool.to_string()),
            tool_state: Some("pending".to_string()),
            model: Some("gpt-5".to_string()),
            updated_at: Some(Utc::now()),
            agents: Vec::new(),
        }
    }

    fn record_stage(id: &str, depends_on: &[&str]) -> RecordStage {
        RecordStage {
            id: id.to_string(),
            name: Some(id.to_string()),
            status: Some("open".to_string()),
            depends_on: depends_on.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        }
    }

    #[test]
    fn associates_only_explicit_sessions_and_terminals() {
        let mut stage = record_stage("implement", &[]);
        stage.agent = Some("opencode".into());
        stage.session = Some("ses_1".into());
        stage.terminal = Some("t7".into());
        let record = WorkflowRecord {
            run: Some("run-1".into()),
            stages: vec![stage, record_stage("review", &["implement"])],
            ..Default::default()
        };
        let mut acts = BTreeMap::new();
        acts.insert("ses_1".to_string(), activity("add upload", "bash"));
        let out = from_record(
            &record,
            &[terminal("t7", "ses_1", "zoetrope / 1")],
            &acts,
            Vec::new(),
            Vec::new(),
        );

        let implement = out.stages.iter().find(|s| s.id == "implement").unwrap();
        assert_eq!(implement.association.state, AssociationState::Linked);
        assert_eq!(
            implement
                .association
                .terminal
                .as_ref()
                .unwrap()
                .address
                .as_deref(),
            Some("t7")
        );
        assert_eq!(
            implement.activity.as_ref().unwrap().tool.as_deref(),
            Some("bash")
        );
        assert_eq!(implement.provider.as_deref(), Some("opencode"));
        assert_eq!(implement.model.as_deref(), Some("gpt-5"));

        // A review stage with no explicit association does not borrow the
        // neighbouring terminal, even though both are in the same place.
        let review = out.stages.iter().find(|s| s.id == "review").unwrap();
        assert_eq!(review.association.state, AssociationState::Missing);
        assert!(review.activity.is_none());
    }

    #[test]
    fn parallel_reviews_share_a_depth_and_feed_one_verify_stage() {
        let record = WorkflowRecord {
            stages: vec![
                record_stage("implement", &[]),
                record_stage("correctness", &["implement"]),
                record_stage("adversarial", &["implement"]),
                record_stage("coderabbit", &["implement"]),
                record_stage("verify", &["correctness", "adversarial", "coderabbit"]),
            ],
            ..Default::default()
        };
        let out = from_record(&record, &[], &BTreeMap::new(), Vec::new(), Vec::new());
        let depth = |id: &str| out.stages.iter().find(|s| s.id == id).unwrap().depth;
        assert_eq!(depth("implement"), 0);
        assert_eq!(depth("correctness"), 1);
        assert_eq!(depth("adversarial"), 1);
        assert_eq!(depth("coderabbit"), 1);
        assert_eq!(depth("verify"), 2);
    }

    #[test]
    fn missing_stale_and_conflicting_associations_are_reported() {
        let mut missing = record_stage("missing", &[]);
        missing.session = Some("ses_missing".into());
        missing.terminal = Some("t404".into());

        let mut a = record_stage("a", &[]);
        a.session = Some("ses_shared".into());
        let mut b = record_stage("b", &[]);
        b.session = Some("ses_shared".into());

        let mut process = record_stage("coderabbit", &[]);
        process.process = Some("coderabbit".into());
        process.status = Some("done".into());

        let record = WorkflowRecord {
            stages: vec![missing, a, b, process],
            ..Default::default()
        };
        let out = from_record(&record, &[], &BTreeMap::new(), Vec::new(), Vec::new());
        assert_eq!(
            out.stages
                .iter()
                .find(|s| s.id == "missing")
                .unwrap()
                .association
                .state,
            AssociationState::Stale
        );
        assert_eq!(
            out.stages
                .iter()
                .find(|s| s.id == "a")
                .unwrap()
                .association
                .state,
            AssociationState::Conflict
        );
        assert_eq!(
            out.stages
                .iter()
                .find(|s| s.id == "b")
                .unwrap()
                .association
                .state,
            AssociationState::Conflict
        );
        assert_eq!(
            out.stages
                .iter()
                .find(|s| s.id == "coderabbit")
                .unwrap()
                .association
                .state,
            AssociationState::Unsupported
        );
    }

    #[test]
    fn beads_run_is_scoped_to_its_root_and_keeps_tracker_separate_from_worktree() {
        let issue = |id: &str, title: &str, status: &str, deps: Vec<BeadDep>| BeadIssue {
            id: id.into(),
            title: title.into(),
            status: Some(status.into()),
            dependencies: deps,
            ..Default::default()
        };
        let parent = |child: &str| BeadDep {
            issue_id: child.into(),
            depends_on_id: "run".into(),
            kind: "parent-child".into(),
        };
        let blocks = |issue: &str, dep: &str| BeadDep {
            issue_id: issue.into(),
            depends_on_id: dep.into(),
            kind: "blocks".into(),
        };
        let issues = vec![
            issue("run", "Delivery", "open", vec![]),
            issue(
                "implement",
                "Implement",
                "closed",
                vec![parent("implement")],
            ),
            issue(
                "review-a",
                "Correctness review",
                "open",
                vec![parent("review-a"), blocks("review-a", "implement")],
            ),
            issue(
                "review-b",
                "Adversarial review",
                "open",
                vec![parent("review-b"), blocks("review-b", "implement")],
            ),
            issue(
                "verify",
                "Verify findings",
                "open",
                vec![
                    parent("verify"),
                    blocks("verify", "review-a"),
                    blocks("verify", "review-b"),
                ],
            ),
            issue("unrelated", "Something else", "open", vec![]),
        ];
        let out = from_beads(
            "run",
            &issues,
            &[],
            &BTreeMap::new(),
            RunScope {
                worktree: Some("/work/tree".into()),
                tracker: Some("/shared/beads".into()),
            },
            Vec::new(),
            Vec::new(),
        )
        .unwrap();

        assert_eq!(out.run.as_deref(), Some("run"));
        assert_eq!(out.worktree.as_deref(), Some("/work/tree"));
        assert_eq!(out.tracker.as_deref(), Some("/shared/beads"));
        assert!(!out.stages.iter().any(|s| s.id == "unrelated"));
        let verify = out.stages.iter().find(|s| s.id == "verify").unwrap();
        assert_eq!(verify.depends_on.len(), 2);
        // Waiting on an open dependency is named on its own; the closed one is
        // not waited on, and neither is a blocker the run recorded.
        assert_eq!(
            verify
                .waiting_on
                .iter()
                .map(|w| w.0.as_str())
                .collect::<Vec<_>>(),
            ["review-a", "review-b"]
        );
        assert!(verify.blockers.is_empty());
        assert_eq!(
            out.stages
                .iter()
                .find(|s| s.id == "implement")
                .unwrap()
                .status
                .as_deref(),
            Some("closed")
        );
    }

    #[test]
    fn a_session_without_its_terminal_is_stale_not_linked() {
        let mut stage = record_stage("review", &[]);
        stage.session = Some("ses_1".into());
        let record = WorkflowRecord {
            stages: vec![stage],
            ..Default::default()
        };
        let out = from_record(
            &record,
            &[],
            &BTreeMap::from([("ses_1".to_string(), activity("review", "read"))]),
            Vec::new(),
            Vec::new(),
        );
        let stage = &out.stages[0];
        assert_eq!(stage.association.state, AssociationState::Stale);
        assert!(
            stage
                .association
                .note
                .as_deref()
                .unwrap()
                .contains("no matching Herdr terminal")
        );
        // The session is still readable, so its activity stays visible.
        assert!(stage.activity.is_some());
    }

    #[test]
    fn a_non_epic_root_still_reaches_its_downstream_stages() {
        let issue = |id: &str, deps: Vec<BeadDep>| BeadIssue {
            id: id.into(),
            title: id.into(),
            status: Some("open".into()),
            dependencies: deps,
            ..Default::default()
        };
        let blocks = |issue: &str, dep: &str| BeadDep {
            issue_id: issue.into(),
            depends_on_id: dep.into(),
            kind: "blocks".into(),
        };
        let issues = vec![
            issue("implement", vec![]),
            issue("review", vec![blocks("review", "implement")]),
            issue("verify", vec![blocks("verify", "review")]),
            issue("unrelated", vec![]),
        ];
        let out = from_beads(
            "implement",
            &issues,
            &[],
            &BTreeMap::new(),
            RunScope::default(),
            Vec::new(),
            Vec::new(),
        )
        .unwrap();
        assert_eq!(
            out.stages.iter().map(|s| s.id.as_str()).collect::<Vec<_>>(),
            vec!["implement", "review", "verify"]
        );
    }

    #[test]
    fn a_shared_upstream_blocker_does_not_pull_in_its_other_dependents() {
        let issue = |id: &str, deps: Vec<BeadDep>| BeadIssue {
            id: id.into(),
            title: id.into(),
            status: Some("open".into()),
            dependencies: deps,
            ..Default::default()
        };
        let blocks = |issue: &str, dep: &str| BeadDep {
            issue_id: issue.into(),
            depends_on_id: dep.into(),
            kind: "blocks".into(),
        };
        let issues = vec![
            issue("setup", vec![]),
            issue("run-stage", vec![blocks("run-stage", "setup")]),
            issue("another-run", vec![blocks("another-run", "setup")]),
        ];
        let out = from_beads(
            "run-stage",
            &issues,
            &[],
            &BTreeMap::new(),
            RunScope::default(),
            Vec::new(),
            Vec::new(),
        )
        .unwrap();
        assert_eq!(
            out.stages.iter().map(|s| s.id.as_str()).collect::<Vec<_>>(),
            vec!["setup", "run-stage"]
        );
    }

    #[test]
    fn beads_metadata_uses_the_existing_explicit_join_keys() {
        let mut issue = BeadIssue {
            id: "stage".into(),
            title: "Implement".into(),
            status: Some("in_progress".into()),
            ..Default::default()
        };
        issue
            .metadata
            .insert("agent_session".into(), "ses_1".into());
        issue.metadata.insert("agent_pane".into(), "t7".into());
        issue
            .metadata
            .insert("agent_provider".into(), "opencode".into());
        issue.metadata.insert("agent_model".into(), "gpt-5".into());
        let out = from_beads(
            "stage",
            &[issue],
            &[terminal("t7", "ses_1", "space / 1")],
            &BTreeMap::from([("ses_1".to_string(), activity("work", "edit"))]),
            RunScope::default(),
            Vec::new(),
            Vec::new(),
        )
        .unwrap();
        let stage = &out.stages[0];
        assert_eq!(stage.association.state, AssociationState::Linked);
        assert_eq!(stage.provider.as_deref(), Some("opencode"));
        assert_eq!(stage.model.as_deref(), Some("gpt-5"));
        // Outcome and live activity are distinct: the stage is in progress and
        // the terminal is working, not "passed".
        assert_eq!(stage.status.as_deref(), Some("in_progress"));
        assert_eq!(
            stage.activity.as_ref().unwrap().state.as_deref(),
            Some("running")
        );
    }

    #[test]
    fn no_workflow_groups_by_place_and_invents_nothing() {
        let terminals = vec![
            terminal("t1", "ses_1", "space-a / 1"),
            terminal("t2", "ses_2", "space-a / 1"),
            terminal("t3", "ses_3", "space-b / 2"),
        ];
        let out = agent_overview(&terminals, Vec::new(), Vec::new());
        assert_eq!(out.mode, OverviewMode::Agents);
        assert!(out.stages.is_empty());
        assert_eq!(out.groups.len(), 2);
        assert_eq!(out.groups[0].place, "space-a / 1");
        assert_eq!(out.groups[0].terminals.len(), 2);
    }

    #[test]
    fn outcome_is_not_derived_from_live_activity() {
        let mut stage = record_stage("review", &[]);
        stage.status = Some("open".into());
        stage.session = Some("ses_1".into());
        let record = WorkflowRecord {
            stages: vec![stage],
            ..Default::default()
        };
        let out = from_record(
            &record,
            &[terminal("t1", "ses_1", "space / 1")],
            &BTreeMap::from([(
                "ses_1".to_string(),
                Activity {
                    state: Some("done".into()),
                    ..Default::default()
                },
            )]),
            Vec::new(),
            Vec::new(),
        );
        let stage = &out.stages[0];
        assert_eq!(stage.status.as_deref(), Some("open"));
        assert_eq!(
            stage.activity.as_ref().unwrap().state.as_deref(),
            Some("done")
        );
    }

    #[test]
    fn a_deadline_is_read_from_both_sources_and_a_malformed_one_is_left_unread() {
        let record: WorkflowRecord = serde_json::from_str(
            r#"{"stages": [
                {"id": "a", "deadline": "2026-12-06T10:00:00Z"},
                {"id": "b", "deadline": "soon"},
                {"id": "c", "deadline": 1765000000},
                {"id": "d"}
            ]}"#,
        )
        .unwrap();
        let out = from_record(&record, &[], &BTreeMap::new(), Vec::new(), Vec::new());
        let deadlines: Vec<_> = out.stages.iter().map(|s| s.deadline).collect();
        let read = DateTime::parse_from_rfc3339("2026-12-06T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(deadlines[0], Some(read));
        assert_eq!(&deadlines[1..], &[None, None, None]);

        for (value, read) in [("2026-12-06T10:00:00Z", true), ("soon", false), ("", false)] {
            let mut issue = BeadIssue {
                id: "s".into(),
                title: "s".into(),
                ..Default::default()
            };
            issue.metadata.insert("deadline".into(), value.into());
            let out = from_beads(
                "s",
                &[issue],
                &[],
                &BTreeMap::new(),
                RunScope::default(),
                Vec::new(),
                Vec::new(),
            )
            .unwrap();
            assert_eq!(out.stages[0].deadline.is_some(), read, "{value:?}");
        }
    }

    #[test]
    fn the_deadline_says_how_long_is_left_or_that_it_has_passed() {
        let now = DateTime::parse_from_rfc3339("2026-12-06T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let stage = |deadline: Option<&str>| {
            let mut stage = record_stage("a", &[]);
            stage.deadline = deadline.map(str::to_string);
            from_record(
                &WorkflowRecord {
                    stages: vec![stage],
                    ..Default::default()
                },
                &[],
                &BTreeMap::new(),
                Vec::new(),
                Vec::new(),
            )
            .stages
            .remove(0)
        };
        assert_eq!(
            stage(Some("2026-12-06T10:01:30Z")).deadline_in(now),
            Some(Deadline::Due("1m 30s".into()))
        );
        assert_eq!(
            stage(Some("2026-12-06T09:59:30Z")).deadline_in(now),
            Some(Deadline::Passed("30s".into()))
        );
        assert_eq!(
            stage(Some("2026-12-06T10:00:00Z")).deadline_in(now),
            Some(Deadline::Passed("0s".into()))
        );
        assert_eq!(stage(None).deadline_in(now), None);
    }

    #[test]
    fn a_finished_stage_waits_on_nothing_however_its_dependencies_stand() {
        let mut review = record_stage("review", &["implement", "later", "later", "missing"]);
        review.status = Some("open".into());
        let mut implement = record_stage("implement", &["later"]);
        implement.status = Some("closed".into());
        let mut later = record_stage("later", &[]);
        later.status = Some("in_progress".into());
        let out = from_record(
            &WorkflowRecord {
                stages: vec![review, implement, later],
                ..Default::default()
            },
            &[],
            &BTreeMap::new(),
            Vec::new(),
            Vec::new(),
        );
        // An open and a missing dependency are waited on, the open one once; a
        // closed one is not. No stage gains a blocker from waiting.
        let waiting = |id: &str| {
            out.stages
                .iter()
                .find(|s| s.id == id)
                .unwrap()
                .waiting_on
                .clone()
        };
        assert_eq!(
            waiting("review"),
            [
                ("later".to_string(), Some("in_progress".to_string())),
                ("missing".to_string(), None)
            ]
        );
        assert!(waiting("implement").is_empty());
        assert!(out.stages.iter().all(|s| s.blockers.is_empty()));
    }

    #[test]
    fn credentials_are_redacted_from_summaries() {
        let text = redact("use sk-abc123 and Authorization: Bearer ghp_deadbeef token=secret");
        assert!(!text.contains("sk-abc123"));
        assert!(!text.contains("ghp_deadbeef"));
        assert!(!text.contains("token=secret"));
        assert!(text.contains("[redacted]"));
    }

    #[test]
    fn record_accepts_a_findings_string_and_a_list() {
        let record: WorkflowRecord = serde_json::from_str(
            r#"{
                "version": 1,
                "run": "r1",
                "stages": [
                    {"id": "a", "findings": "one\ntwo"},
                    {"id": "b", "findings": ["three"], "dependencies": ["a"]}
                ]
            }"#,
        )
        .unwrap();
        assert_eq!(record.stages[0].findings, vec!["one", "two"]);
        assert_eq!(record.stages[1].depends_on, vec!["a"]);
    }

    #[test]
    fn export_metadata_written_as_a_string_is_understood() {
        let issue: BeadIssue = serde_json::from_str(
            r#"{
                "id": "x",
                "title": "t",
                "metadata": "{\"agent_session\":\"ses_1\",\"agent_pane\":\"w1:p2\"}",
                "dependencies": []
            }"#,
        )
        .unwrap();
        assert_eq!(issue.meta("agent_session"), Some("ses_1"));
        assert_eq!(issue.meta("agent_pane"), Some("w1:p2"));
        assert_eq!(split_pane("w1:p2"), (TerminalKind::Pane, "w1:p2"));
        assert_eq!(split_pane("t7"), (TerminalKind::Terminal, "t7"));
    }
    #[test]
    fn the_workflow_doc_states_the_stale_rule_the_lanes_apply() {
        const DOC: &str = include_str!("../../docs/WORKFLOW.md");
        assert_eq!(
            DOC.matches("## Where the data comes from").count(),
            1,
            "the section heading appears once"
        );
        // A stale stage whose session can still be read does draw rows. That
        // is the accepted rule, so the document must not deny it.
        let record = WorkflowRecord {
            stages: vec![RecordStage {
                id: "s".into(),
                session: Some("a".into()),
                ..Default::default()
            }],
            ..Default::default()
        };
        let readable = BTreeMap::from([(
            "a".into(),
            Activity {
                provider: Some("claude".into()),
                ..Default::default()
            },
        )]);
        let out = from_record(&record, &[], &readable, Vec::new(), Vec::new());
        assert_eq!(out.stages[0].association.state, AssociationState::Stale);
        assert!(out.stages[0].activity_session().is_some());
        assert!(
            !DOC.contains("stale or conflicting stage is labelled that way in its lane header and shows no activity"),
            "the doc says a stale stage shows no activity"
        );
    }

    #[test]
    fn agent_tree_places_each_child_under_its_parent() {
        let agent = |id: &str, parent: Option<&str>| AgentActivity {
            id: id.to_string(),
            parent: parent.map(str::to_string),
            ..Default::default()
        };
        // Spawn order interleaves two branches, and `orphan` names a parent
        // that the tree does not hold.
        let activity = Activity {
            agents: vec![
                agent("main", None),
                agent("b", Some("main")),
                agent("orphan", Some("gone")),
                agent("a", Some("main")),
                agent("b1", Some("b")),
            ],
            ..Default::default()
        };
        let tree: Vec<(&str, usize)> = activity
            .agent_tree()
            .into_iter()
            .map(|(a, depth)| (a.id.as_str(), depth))
            .collect();
        assert_eq!(
            tree,
            vec![("main", 0), ("b", 1), ("b1", 2), ("a", 1), ("orphan", 0)]
        );
    }

    #[test]
    fn agent_tree_keeps_agents_whose_parents_only_reach_each_other() {
        let agent = |id: &str, parent: &str| AgentActivity {
            id: id.to_string(),
            parent: Some(parent.to_string()),
            ..Default::default()
        };
        let tree = |agents: Vec<AgentActivity>| {
            Activity {
                agents,
                ..Default::default()
            }
            .agent_tree()
            .into_iter()
            .map(|(a, depth)| (a.id.to_string(), depth))
            .collect::<Vec<_>>()
        };
        // `z` hangs off a cycle, so no walk from a parentless agent finds it.
        assert_eq!(
            tree(vec![agent("x", "y"), agent("y", "x"), agent("z", "x")]),
            vec![
                ("x".to_string(), 0),
                ("y".to_string(), 1),
                ("z".to_string(), 1)
            ]
        );
        assert_eq!(tree(vec![agent("x", "x")]), vec![("x".to_string(), 0)]);
    }

    #[test]
    fn first_line_skips_lines_that_are_only_whitespace() {
        assert_eq!(
            first_line("   \n  real content here  \n"),
            "real content here"
        );
        assert_eq!(first_line("   "), "");
    }
}
