//! A small read-only terminal view for the workflow snapshot.
//!
//! It deliberately does not reuse `App`: the session graph owns a playhead,
//! camera and replay loop, while this view is a live list with a detail pane.
//! Keeping them apart is what preserves the existing single-session behaviour.

use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use crossterm::event::{Event, EventStream, KeyCode, KeyEventKind, KeyModifiers};
use futures::StreamExt;
use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Clear, Paragraph, Wrap};
use tokio::sync::mpsc;

use crate::ui::truncate;
use crate::workflow::model::*;
use crate::workflow::source::{self, LoadOptions};

const GOLD: Color = Color::Indexed(178);
const GREEN: Color = Color::Green;
const RED: Color = Color::Red;
const MUTED: Color = Color::Gray;
const TEXT: Color = Color::White;

pub async fn run(options: LoadOptions, refresh: Duration) -> Result<()> {
    let initial = tokio::task::spawn_blocking({
        let options = options.clone();
        move || source::load(&options)
    })
    .await
    .context("loading workflow")?;
    let mut view = View::new(initial).with_options(options.clone());
    let mut terminal = ratatui::init();

    let (tx, mut rx) = mpsc::channel::<Overview>(2);
    let (refresh_tx, refresh_rx) = mpsc::unbounded_channel::<()>();
    tokio::spawn(refresh_loop(options, refresh, refresh_rx, tx, source::load));

    let (event_tx, mut event_rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut reader = EventStream::new();
        while let Some(Ok(event)) = reader.next().await {
            if event_tx.send(event).is_err() {
                break;
            }
        }
    });

    let mut tick = tokio::time::interval(Duration::from_millis(250));
    let result = loop {
        if let Err(e) = terminal.draw(|frame| view.draw(frame)) {
            break Err(e.into());
        }
        tokio::select! {
            _ = tick.tick() => {}
            Some(snapshot) = rx.recv() => view.replace(snapshot),
            Some(event) = event_rx.recv() => {
                match view.handle(event) {
                    Action::None => {}
                    Action::Quit => break Ok(()),
                    Action::Refresh => {
                        let _ = refresh_tx.send(());
                    }
                    Action::OpenGraph(args) => {
                        ratatui::restore();
                        let exe = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("zoe"));
                        let outcome = Command::new(exe).args(&args).status();
                        terminal = ratatui::init();
                        match outcome {
                            Ok(status) if status.success() => {}
                            Ok(status) => view.message = Some(format!("session graph exited with {status}")),
                            Err(e) => view.message = Some(format!("could not open the session graph: {e}")),
                        }
                    }
                }
            }
        }
    };

    ratatui::restore();
    result
}

/// The only place a snapshot is loaded after start, so the timer and the
/// manual refresh never run at once. A manual refresh that arrives while a
/// load is in flight is dropped: that load is about to update the view.
async fn refresh_loop<F>(
    options: LoadOptions,
    refresh: Duration,
    mut manual: mpsc::UnboundedReceiver<()>,
    tx: mpsc::Sender<Overview>,
    load: F,
) where
    F: Fn(&LoadOptions) -> Overview + Send + Sync + 'static,
{
    let mut tick = tokio::time::interval(refresh);
    tick.tick().await; // The immediate first tick; the view already has data.
    let load = Arc::new(load);
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            request = manual.recv() => {
                // `None` only once the view is gone.
                if request.is_none() {
                    break;
                }
            }
        }
        let snapshot = {
            let options = options.clone();
            let load = Arc::clone(&load);
            tokio::task::spawn_blocking(move || load(&options)).await
        };
        while manual.try_recv().is_ok() {}
        match snapshot {
            Ok(snapshot) => {
                if tx.send(snapshot).await.is_err() {
                    break;
                }
            }
            Err(_) => break,
        }
    }
}

struct View {
    overview: Overview,
    options: LoadOptions,
    selected: Option<String>,
    message: Option<String>,
    help: bool,
    detail_scroll: u16,
}

enum Action {
    None,
    Quit,
    Refresh,
    OpenGraph(Vec<String>),
}

impl View {
    fn new(overview: Overview) -> Self {
        let selected = first_key(&overview);
        View {
            overview,
            options: LoadOptions::default(),
            selected,
            message: None,
            help: false,
            detail_scroll: 0,
        }
    }

    fn with_options(mut self, options: LoadOptions) -> Self {
        self.options = options;
        self
    }

    fn replace(&mut self, overview: Overview) {
        let keep = self.selected.clone();
        self.overview = overview;
        let keys = self.keys();
        self.selected = keep
            .filter(|k| keys.contains(k))
            .or_else(|| first_key(&self.overview));
        self.detail_scroll = 0;
    }

    fn keys(&self) -> Vec<String> {
        match self.overview.mode {
            OverviewMode::Workflow => self.overview.stages.iter().map(stage_key).collect(),
            OverviewMode::Agents => self
                .overview
                .groups
                .iter()
                .flat_map(|g| g.terminals.iter().map(terminal_key))
                .collect(),
        }
    }

    fn handle(&mut self, event: Event) -> Action {
        let Event::Key(key) = event else {
            return Action::None;
        };
        if key.kind == KeyEventKind::Release {
            return Action::None;
        }
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        match key.code {
            KeyCode::Char('q') | KeyCode::Char('Q') => Action::Quit,
            KeyCode::Char('c') | KeyCode::Char('C') if ctrl => Action::Quit,
            KeyCode::Esc => {
                if self.help {
                    self.help = false;
                } else {
                    self.message = None;
                }
                Action::None
            }
            KeyCode::Char('?') => {
                self.help = !self.help;
                Action::None
            }
            KeyCode::Char('j') | KeyCode::Down => {
                self.move_selection(1);
                Action::None
            }
            KeyCode::Char('k') | KeyCode::Up => {
                self.move_selection(-1);
                Action::None
            }
            KeyCode::Char('J') => {
                self.detail_scroll = self.detail_scroll.saturating_add(3);
                Action::None
            }
            KeyCode::Char('K') => {
                self.detail_scroll = self.detail_scroll.saturating_sub(3);
                Action::None
            }
            KeyCode::Char('r') | KeyCode::Char('R') => Action::Refresh,
            KeyCode::Char('f') | KeyCode::Char('F') => {
                match self.selected_terminal() {
                    Some(terminal) => match focus(&terminal) {
                        Ok(()) => {
                            self.message = Some(format!(
                                "focused {}",
                                terminal
                                    .address
                                    .as_deref()
                                    .or(terminal.pane.as_deref())
                                    .unwrap_or("terminal")
                            ));
                        }
                        Err(e) => self.message = Some(e),
                    },
                    None => {
                        self.message = Some(
                            "no explicit terminal association for this row; nothing was focused"
                                .to_string(),
                        );
                    }
                }
                Action::None
            }
            KeyCode::Char('g') | KeyCode::Char('G') => match self.open_graph_args() {
                Some(args) => Action::OpenGraph(args),
                None => {
                    self.message = Some("no explicit session association for this row".to_string());
                    Action::None
                }
            },
            _ => Action::None,
        }
    }

    fn move_selection(&mut self, delta: isize) {
        let keys = self.keys();
        if keys.is_empty() {
            self.selected = None;
            return;
        }
        let current = self
            .selected
            .as_ref()
            .and_then(|k| keys.iter().position(|x| x == k))
            .unwrap_or(0) as isize;
        let next = (current + delta).clamp(0, keys.len() as isize - 1) as usize;
        self.selected = Some(keys[next].clone());
        self.detail_scroll = 0;
    }

    fn selected_stage(&self) -> Option<&Stage> {
        let key = self.selected.as_deref()?;
        self.overview.stages.iter().find(|s| stage_key(s) == key)
    }

    fn selected_terminal(&self) -> Option<TerminalObs> {
        if self.overview.mode == OverviewMode::Workflow {
            return self
                .selected_stage()
                .and_then(|s| s.association.terminal.clone());
        }
        let key = self.selected.as_deref()?;
        self.overview
            .groups
            .iter()
            .flat_map(|g| g.terminals.iter())
            .find(|t| terminal_key(t) == key)
            .cloned()
    }

    fn open_graph_args(&self) -> Option<Vec<String>> {
        if self.overview.mode == OverviewMode::Agents {
            let terminal = self.selected_terminal()?;
            let session = terminal.session?;
            return Some(graph_args(&session, terminal.agent.as_deref()));
        }
        let stage = self.selected_stage()?;
        let session = stage.session.clone().or_else(|| {
            stage
                .association
                .terminal
                .as_ref()
                .and_then(|t| t.session.clone())
        })?;
        Some(graph_args(&session, stage.provider.as_deref()))
    }

    fn draw(&mut self, frame: &mut Frame) {
        let area = frame.area();
        let [head, body, foot] = Layout::vertical([
            Constraint::Length(4),
            Constraint::Fill(1),
            Constraint::Length(1),
        ])
        .areas(area);
        self.draw_header(frame, head);
        let (list_area, detail_area) = if body.width >= 100 {
            let [left, right] =
                Layout::horizontal([Constraint::Percentage(46), Constraint::Percentage(54)])
                    .areas(body);
            (left, right)
        } else {
            let [top, bottom] =
                Layout::vertical([Constraint::Percentage(45), Constraint::Percentage(55)])
                    .areas(body);
            (top, bottom)
        };
        self.draw_list(frame, list_area);
        self.draw_detail(frame, detail_area);
        self.draw_footer(frame, foot);
        if self.help {
            self.draw_help(frame, area);
        }
    }

    fn draw_header(&self, frame: &mut Frame, area: Rect) {
        let mode = match self.overview.mode {
            OverviewMode::Workflow => "workflow",
            OverviewMode::Agents => "agents (no workflow record)",
        };
        let mut lines = vec![Line::from(vec![
            Span::styled(
                " zoe workflow ",
                Style::default().fg(GOLD).add_modifier(Modifier::BOLD),
            ),
            Span::styled(format!("· {mode}"), Style::default().fg(MUTED)),
        ])];
        lines.push(Line::from(Span::styled(
            format!(
                " {}",
                truncate(&self.overview.title, area.width.saturating_sub(2) as usize)
            ),
            Style::default().fg(TEXT).add_modifier(Modifier::BOLD),
        )));
        let mut scope = Vec::new();
        if let Some(run) = &self.overview.run {
            scope.push(format!("run {run}"));
        }
        if let Some(worktree) = &self.overview.worktree {
            scope.push(format!("worktree {worktree}"));
        }
        if let Some(tracker) = &self.overview.tracker {
            scope.push(format!("tracker {tracker}"));
        }
        let sources = self
            .overview
            .sources
            .iter()
            .map(|s| format!("{}: {}", s.name, source_word(s)))
            .collect::<Vec<_>>()
            .join(" · ");
        let mut line = scope.join(" · ");
        if !sources.is_empty() {
            if !line.is_empty() {
                line.push_str(" · ");
            }
            line.push_str(&sources);
        }
        lines.push(Line::from(Span::styled(
            format!(
                " {}",
                truncate(&line, area.width.saturating_sub(2) as usize)
            ),
            Style::default().fg(MUTED),
        )));
        frame.render_widget(
            Paragraph::new(lines).block(
                Block::default()
                    .borders(Borders::BOTTOM)
                    .border_style(Style::default().fg(MUTED)),
            ),
            area,
        );
    }

    fn draw_list(&self, frame: &mut Frame, area: Rect) {
        let entries = self.entries();
        let selected_display = entries
            .iter()
            .position(|e| e.key.as_deref() == self.selected.as_deref())
            .unwrap_or(0);
        let inner_h = area.height.saturating_sub(2) as usize;
        let top = selected_display.saturating_sub(inner_h / 2);
        let lines: Vec<Line> = entries.into_iter().map(|e| e.line).collect();
        let block = Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(MUTED))
            .title_top(Line::from(" stages ").style(Style::default().fg(GOLD)));
        frame.render_widget(
            Paragraph::new(lines).block(block).scroll((top as u16, 0)),
            area,
        );
    }

    fn entries(&self) -> Vec<Entry> {
        let mut out = Vec::new();
        match self.overview.mode {
            OverviewMode::Workflow => {
                if self.overview.stages.is_empty() {
                    out.push(Entry::plain(" no stages in this workflow record"));
                }
                for stage in &self.overview.stages {
                    let key = stage_key(stage);
                    let selected = self.selected.as_deref() == Some(key.as_str());
                    let indent = "  ".repeat(stage.depth);
                    let (glyph, colour) = outcome_mark(stage.status.as_deref());
                    let assigned = stage.assigned().unwrap_or("-");
                    let activity = stage
                        .activity
                        .as_ref()
                        .and_then(|a| a.state.as_deref())
                        .unwrap_or("-");
                    let text = format!(
                        "{indent}{glyph} {}  [{}]  {assigned}  {activity}",
                        stage.name,
                        stage.status.as_deref().unwrap_or("unknown")
                    );
                    out.push(Entry {
                        key: Some(key),
                        line: Line::from(Span::styled(
                            truncate(&text, self.list_width()),
                            if selected {
                                Style::default().fg(GOLD).add_modifier(Modifier::BOLD)
                            } else {
                                Style::default().fg(colour)
                            },
                        )),
                    });
                }
            }
            OverviewMode::Agents => {
                if self.overview.groups.is_empty() {
                    out.push(Entry::plain(" no Herdr terminals found"));
                }
                for group in &self.overview.groups {
                    out.push(Entry::plain(&format!(" {} ", group.place)));
                    for terminal in &group.terminals {
                        let key = terminal_key(terminal);
                        let selected = self.selected.as_deref() == Some(key.as_str());
                        let name = terminal
                            .address
                            .as_deref()
                            .or(terminal.pane.as_deref())
                            .unwrap_or("terminal");
                        let agent = terminal.agent.as_deref().unwrap_or("-");
                        let status = terminal.status.as_deref().unwrap_or("-");
                        let text = format!("  {name}  {agent}  {status}");
                        out.push(Entry {
                            key: Some(key),
                            line: Line::from(Span::styled(
                                truncate(&text, self.list_width()),
                                if selected {
                                    Style::default().fg(GOLD).add_modifier(Modifier::BOLD)
                                } else {
                                    Style::default().fg(TEXT)
                                },
                            )),
                        });
                    }
                }
            }
        }
        out
    }

    fn list_width(&self) -> usize {
        // A safe cap for a one-line list; the renderer truncates again if the
        // pane is narrower.
        96
    }

    fn draw_detail(&self, frame: &mut Frame, area: Rect) {
        let lines = if self.overview.mode == OverviewMode::Workflow {
            self.stage_detail()
        } else {
            self.agent_detail()
        };
        let mut all = Vec::new();
        if !self.overview.errors.is_empty() {
            for e in &self.overview.errors {
                all.push(Line::from(Span::styled(
                    format!(" ! {e}"),
                    Style::default().fg(RED),
                )));
            }
            all.push(Line::from(""));
        }
        all.extend(lines);
        let block = Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(MUTED))
            .title_top(Line::from(" detail ").style(Style::default().fg(GOLD)));
        frame.render_widget(
            Paragraph::new(all)
                .block(block)
                .wrap(Wrap { trim: true })
                .scroll((self.detail_scroll, 0)),
            area,
        );
    }

    fn stage_detail(&self) -> Vec<Line<'static>> {
        let Some(stage) = self.selected_stage() else {
            return vec![Line::from("select a stage")];
        };
        let mut out = vec![
            heading(&stage.name),
            row("outcome", stage.status.as_deref().unwrap_or("not recorded")),
            row(
                "source",
                match stage.source {
                    StageSource::Beads => "Beads",
                    StageSource::Record => "workflow record",
                },
            ),
            row("assigned", stage.assigned().unwrap_or("not recorded")),
        ];
        if stage.process.is_some() {
            out.push(row("kind", "process, not an agent session"));
        }
        if let Some(provider) = &stage.provider {
            out.push(row("provider", provider));
        }
        if let Some(model) = &stage.model {
            out.push(row("model", model));
        }
        let (link, note) = match stage.association.state {
            AssociationState::Linked => ("linked", None),
            AssociationState::Missing => ("missing", stage.association.note.as_deref()),
            AssociationState::Stale => ("stale", stage.association.note.as_deref()),
            AssociationState::Conflict => ("conflict", stage.association.note.as_deref()),
            AssociationState::Unsupported => ("unsupported", stage.association.note.as_deref()),
        };
        out.push(row("association", link));
        if let Some(note) = note {
            out.push(row("", note));
        }
        if let Some(t) = &stage.association.terminal {
            let name = t
                .address
                .as_deref()
                .or(t.pane.as_deref())
                .unwrap_or("terminal");
            out.push(row("terminal", &format!("{name} ({})", t.source.name())));
            if let Some(pane) = &t.pane {
                out.push(row("pane", pane));
            }
            if let Some(session) = &t.session {
                out.push(row("terminal session", session));
            }
            if let Some(place) = &t.place {
                out.push(row("place", place));
            }
            if let Some(status) = &t.status {
                out.push(row("terminal status", status));
            }
        } else if let Some(terminal) = &stage.terminal {
            out.push(row("terminal", terminal));
        }
        if let Some(session) = &stage.session {
            out.push(row("session", session));
        }
        if let Some(task) = &stage.task {
            out.push(row("task", task));
        }
        if let Some(activity) = &stage.activity {
            let state = activity.state.as_deref().unwrap_or("unknown");
            out.push(row("activity", state));
            if let Some(provider) = &activity.provider {
                out.push(row("activity from", provider));
            }
            if let Some(task) = &activity.task {
                out.push(row("latest prompt", task));
            }
            if let Some(tool) = &activity.tool {
                let state = activity.tool_state.as_deref().unwrap_or("?");
                out.push(row("latest tool", &format!("{tool} ({state})")));
            }
            if let Some(ts) = activity.updated_at {
                out.push(row("last activity", &age(ts)));
            }
        } else if stage.association.state == AssociationState::Linked {
            out.push(row("activity", "no activity read from the session"));
        }
        if !stage.depends_on.is_empty() {
            out.push(row("depends on", &stage.depends_on.join(", ")));
        }
        if let Some(reference) = &stage.reference {
            out.push(row("reference", reference));
        }
        if let Some(elapsed) = &stage.elapsed {
            out.push(row("elapsed", elapsed));
        }
        if !stage.findings.is_empty() {
            out.push(section("findings"));
            for f in &stage.findings {
                out.push(bullet(f));
            }
        }
        if !stage.blockers.is_empty() {
            out.push(section("blockers"));
            for b in &stage.blockers {
                out.push(bullet(b));
            }
        }
        out.push(Line::from(""));
        out.push(Line::from(Span::styled(
            " Enter/click is not needed: this pane follows the selection",
            Style::default().fg(MUTED),
        )));
        out
    }

    fn agent_detail(&self) -> Vec<Line<'static>> {
        let Some(t) = self.selected_terminal() else {
            return vec![Line::from("select a terminal")];
        };
        let mut out = vec![
            heading(
                t.address
                    .as_deref()
                    .or(t.pane.as_deref())
                    .unwrap_or("terminal"),
            ),
            row("source", t.source.name()),
            row("agent", t.agent.as_deref().unwrap_or("not reported")),
            row("status", t.status.as_deref().unwrap_or("not reported")),
        ];
        if let Some(place) = &t.place {
            out.push(row("place", place));
        }
        if let Some(cwd) = &t.cwd {
            out.push(row("cwd", cwd));
        }
        if let Some(title) = &t.title {
            out.push(row("title", title));
        }
        if let Some(session) = &t.session {
            out.push(row("session", session));
        }
        if let Some(activity) = &t.activity {
            out.push(section("session activity"));
            if let Some(state) = &activity.state {
                out.push(row("agent", state));
            }
            if let Some(provider) = &activity.provider {
                out.push(row("provider", provider));
            }
            if let Some(model) = &activity.model {
                out.push(row("model", model));
            }
            if let Some(task) = &activity.task {
                out.push(row("latest prompt", task));
            }
            if let Some(tool) = &activity.tool {
                out.push(row(
                    "latest tool",
                    &format!(
                        "{} ({})",
                        tool,
                        activity.tool_state.as_deref().unwrap_or("?")
                    ),
                ));
            }
        }
        out.push(Line::from(""));
        out.push(Line::from(Span::styled(
            " No dependencies are inferred in this view.",
            Style::default().fg(MUTED),
        )));
        out
    }

    fn draw_footer(&self, frame: &mut Frame, area: Rect) {
        let text = self.message.clone().unwrap_or_else(|| {
            " j/k move · f focus terminal · g open session graph · r refresh · ? help · q quit "
                .to_string()
        });
        frame.render_widget(
            Paragraph::new(Line::from(Span::styled(
                truncate(&text, area.width as usize),
                Style::default().fg(if self.message.is_some() { GOLD } else { MUTED }),
            ))),
            area,
        );
    }

    fn draw_help(&self, frame: &mut Frame, area: Rect) {
        let w = area.width.min(66);
        let h = area.height.min(17);
        if w < 28 || h < 8 {
            return;
        }
        let popup = Rect::new(
            area.x + (area.width - w) / 2,
            area.y + (area.height - h) / 2,
            w,
            h,
        );
        frame.render_widget(Clear, popup);
        let lines = vec![
            Line::from(""),
            Line::from(Span::styled(
                " j / k      move between rows",
                Style::default().fg(TEXT),
            )),
            Line::from(Span::styled(
                " f          focus the explicitly associated Herdr terminal",
                Style::default().fg(TEXT),
            )),
            Line::from(Span::styled(
                " g          open the session graph for the selected row",
                Style::default().fg(TEXT),
            )),
            Line::from(Span::styled(
                " J / K      scroll the detail pane",
                Style::default().fg(TEXT),
            )),
            Line::from(Span::styled(
                " r          read all sources again now",
                Style::default().fg(TEXT),
            )),
            Line::from(Span::styled(
                " ? / esc    close this help",
                Style::default().fg(TEXT),
            )),
            Line::from(Span::styled(" q          quit", Style::default().fg(TEXT))),
            Line::from(""),
            Line::from(Span::styled(
                " The view is read-only: it never sends prompts, changes a tracker, or opens a PR.",
                Style::default().fg(MUTED),
            )),
            Line::from(Span::styled(
                " Workflow outcome comes from the record or Beads; live activity comes from Herdr and session readers.",
                Style::default().fg(MUTED),
            )),
        ];
        frame.render_widget(
            Paragraph::new(lines)
                .block(
                    Block::default()
                        .borders(Borders::ALL)
                        .border_style(Style::default().fg(GOLD))
                        .title_top(
                            Line::from(" workflow overview ")
                                .centered()
                                .style(Style::default().fg(GOLD)),
                        ),
                )
                .wrap(Wrap { trim: true }),
            popup,
        );
    }
}

struct Entry {
    key: Option<String>,
    line: Line<'static>,
}

impl Entry {
    fn plain(text: &str) -> Self {
        Entry {
            key: None,
            line: Line::from(Span::styled(text.to_string(), Style::default().fg(MUTED))),
        }
    }
}

fn first_key(overview: &Overview) -> Option<String> {
    match overview.mode {
        OverviewMode::Workflow => overview.stages.first().map(stage_key),
        OverviewMode::Agents => overview
            .groups
            .first()
            .and_then(|g| g.terminals.first())
            .map(terminal_key),
    }
}

fn stage_key(stage: &Stage) -> String {
    format!("stage:{}", stage.id)
}

fn terminal_key(t: &TerminalObs) -> String {
    format!(
        "terminal:{}",
        t.address
            .as_deref()
            .or(t.pane.as_deref())
            .or(t.session.as_deref())
            .unwrap_or("unknown")
    )
}

fn outcome_mark(status: Option<&str>) -> (&'static str, Color) {
    match status.map(str::to_ascii_lowercase).as_deref() {
        Some("closed" | "done" | "passed") => ("✓", GREEN),
        Some("in_progress" | "working" | "running") => ("●", GOLD),
        Some("blocked" | "failed" | "error") => ("✗", RED),
        Some("open" | "ready") => ("○", TEXT),
        Some(_) => ("·", TEXT),
        None => ("·", MUTED),
    }
}

fn source_word(note: &SourceNote) -> String {
    match note.state {
        SourceState::Ok => note.detail.clone(),
        SourceState::Missing => format!("missing ({})", note.detail),
        SourceState::Error => format!("error ({})", note.detail),
    }
}

fn heading(text: &str) -> Line<'static> {
    Line::from(Span::styled(
        format!(" {text}"),
        Style::default().fg(TEXT).add_modifier(Modifier::BOLD),
    ))
}

fn row(label: &str, value: &str) -> Line<'static> {
    Line::from(vec![
        Span::styled(format!(" {label:<16}"), Style::default().fg(MUTED)),
        Span::styled(value.to_string(), Style::default().fg(TEXT)),
    ])
}

fn section(text: &str) -> Line<'static> {
    Line::from(Span::styled(
        format!(" {text}"),
        Style::default().fg(GOLD).add_modifier(Modifier::BOLD),
    ))
}

fn bullet(text: &str) -> Line<'static> {
    Line::from(Span::styled(
        format!("   - {text}"),
        Style::default().fg(TEXT),
    ))
}

fn age(ts: chrono::DateTime<chrono::Utc>) -> String {
    let secs = (chrono::Utc::now() - ts).num_seconds().max(0);
    format!("{} ago", format_elapsed(secs))
}

fn graph_args(session: &str, provider: Option<&str>) -> Vec<String> {
    if session.starts_with("ses_") {
        return vec![
            "--opencode".to_string(),
            "--follow".to_string(),
            session.to_string(),
        ];
    }
    let mut args = Vec::new();
    if let Some(provider) = provider
        && matches!(provider.to_ascii_lowercase().as_str(), "claude" | "codex")
    {
        args.push("--provider".to_string());
        args.push(provider.to_ascii_lowercase());
    }
    args.push("--follow".to_string());
    args.push(session.to_string());
    args
}

fn focus(t: &TerminalObs) -> std::result::Result<(), String> {
    match t.source {
        TerminalSource::App => {
            let address = t
                .address
                .as_deref()
                .ok_or_else(|| "Herdr app terminal has no address".to_string())?;
            run_command(
                "herdr-app",
                &["do", "pane.focus", "--terminal", address],
            )
        }
        TerminalSource::Pane => {
            let pane = t
                .pane
                .as_deref()
                .ok_or_else(|| "Herdr pane has no id".to_string())?;
            if t.agent.is_some() {
                run_command("herdr", &["agent", "focus", pane])
            } else {
                run_command("herdr", &["pane", "focus", "--pane", pane])
            }
        }
        TerminalSource::Core => Err(
            "only Herdr Core knows this terminal; this view cannot focus it without a Herdr app or pane association".to_string(),
        ),
    }
}

fn run_command(program: &str, args: &[&str]) -> std::result::Result<(), String> {
    match Command::new(program).args(args).output() {
        Ok(output) if output.status.success() => Ok(()),
        Ok(output) => {
            let err = String::from_utf8_lossy(&output.stderr).trim().to_string();
            Err(if err.is_empty() {
                format!("{program} {} failed", args.join(" "))
            } else {
                err
            })
        }
        Err(e) => Err(format!("{program}: {e}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn a_manual_refresh_during_a_load_is_dropped() {
        let calls = Arc::new(AtomicUsize::new(0));
        let in_flight = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let release = Arc::new(Barrier::new(2));
        let load = {
            let (calls, in_flight, peak, release) = (
                Arc::clone(&calls),
                Arc::clone(&in_flight),
                Arc::clone(&peak),
                Arc::clone(&release),
            );
            move |_: &LoadOptions| {
                let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                let live = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(live, Ordering::SeqCst);
                // The first load hangs until the test has pressed `r`.
                if n == 1 {
                    release.wait();
                }
                in_flight.fetch_sub(1, Ordering::SeqCst);
                Overview::empty(OverviewMode::Agents, "test")
            }
        };
        let (tx, mut rx) = mpsc::channel(2);
        let (refresh_tx, refresh_rx) = mpsc::unbounded_channel();
        tokio::spawn(refresh_loop(
            LoadOptions::default(),
            Duration::from_secs(3600),
            refresh_rx,
            tx,
            load,
        ));

        refresh_tx.send(()).unwrap();
        while in_flight.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        refresh_tx.send(()).unwrap();
        std::thread::spawn(move || release.wait());
        rx.recv().await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(peak.load(Ordering::SeqCst), 1);

        // Idle again, `r` loads.
        refresh_tx.send(()).unwrap();
        rx.recv().await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
}
