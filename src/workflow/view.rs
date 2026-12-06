//! A small read-only terminal view for the workflow snapshot.
//!
//! It deliberately does not reuse `App`: the session graph owns a playhead,
//! camera and replay loop, while this view is a live list with a detail pane.
//! Keeping them apart is what preserves the existing single-session behaviour.

use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};
use unicode_width::UnicodeWidthStr;

use anyhow::{Context, Result};
use crossterm::event::{Event, EventStream, KeyCode, KeyEventKind, KeyModifiers};
use futures::StreamExt;
use ratatui::Frame;
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Clear, Paragraph, Wrap};
use tokio::sync::mpsc;

use crate::fact::AgentKind;
use crate::state::session::ToolState;
use crate::ui::truncate;
use crate::workflow::lanes::{self, Track, tool_spans};
use crate::workflow::model::*;
use crate::workflow::source::{self, LoadOptions};

const GOLD: Color = Color::Indexed(178);
/// Tool calls that ended well, in a green that leaves red and gold to stand out.
const RAN: Color = Color::Indexed(71);
/// Agent rows drawn for one lane before the rest are counted.
const MAX_LANE_AGENTS: usize = 12;
const GREEN: Color = Color::Green;
const RED: Color = Color::Red;
const MUTED: Color = Color::Gray;
const TEXT: Color = Color::White;

/// Agent rows shown under one stage in the list. The rest are counted on one
/// row; the detail pane holds the whole tree.
const TREE_ROWS: usize = 6;

/// Levels past this one share the widest indent, so no row grows with the
/// depth of the chain it hangs from.
const AGENT_INDENT_MAX: usize = 10;

pub async fn run(options: LoadOptions, refresh: Duration) -> Result<()> {
    let initial = tokio::task::spawn_blocking({
        let options = options.clone();
        move || source::load(&options)
    })
    .await
    .context("loading workflow")?;
    let mut view = View::new(initial).with_options(options.clone());
    let mut terminal = ratatui::init();

    let (tx, mut rx) = mpsc::channel::<Update>(2);
    let (refresh_tx, refresh_rx) = mpsc::unbounded_channel::<()>();
    tokio::spawn(refresh_loop(
        options,
        refresh,
        refresh_rx,
        tx.clone(),
        source::load,
    ));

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
    let mut last = Instant::now();
    let result = loop {
        let now = Instant::now();
        view.lanes.advance(now - last);
        last = now;
        if let Err(e) = terminal.draw(|frame| view.draw(frame)) {
            break Err(e.into());
        }
        tokio::select! {
            _ = tick.tick() => {}
            Some(update) = rx.recv() => match update {
                Update::Snapshot(snapshot) => view.replace(*snapshot),
                Update::Message(message) => view.message = Some(message),
            },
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
                    Action::Focus(terminal) => {
                        // Off the draw loop: a wedged Herdr must not stop drawing or key input.
                        let label = terminal
                            .address
                            .as_deref()
                            .or(terminal.pane.as_deref())
                            .unwrap_or("terminal")
                            .to_string();
                        let tx = tx.clone();
                        tokio::spawn(async move {
                            let outcome =
                                tokio::task::spawn_blocking(move || focus(&terminal)).await;
                            let message = match outcome {
                                Ok(Ok(())) => format!("focused {label}"),
                                Ok(Err(e)) => e,
                                Err(e) => format!("could not focus {label}: {e}"),
                            };
                            let _ = tx.send(Update::Message(message)).await;
                        });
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
    tx: mpsc::Sender<Update>,
    load: F,
) where
    F: Fn(&LoadOptions) -> Overview + Send + Sync + 'static,
{
    let mut tick = tokio::time::interval(refresh);
    // A load slower than the period must not queue ticks and then run them back to back.
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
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
                if tx.send(Update::Snapshot(Box::new(snapshot))).await.is_err() {
                    break;
                }
            }
            // Report a load that panicked and carry on: the next tick retries,
            // so the view is not left frozen on a stale snapshot without a word.
            Err(e) => {
                if tx
                    .send(Update::Message(format!("refresh failed: {e}")))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        }
    }
}

/// What the refresh loop hands the event loop.
#[derive(Debug)]
enum Update {
    Snapshot(Box<Overview>),
    Message(String),
}

struct View {
    overview: Overview,
    options: LoadOptions,
    selected: Option<String>,
    message: Option<String>,
    help: bool,
    detail_scroll: u16,
    layout: ViewLayout,
    lanes: lanes::Lanes,
    /// Whether the list shows the agent rows under each stage.
    tree_open: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ViewLayout {
    List,
    Lanes,
}

enum Action {
    None,
    Quit,
    Refresh,
    OpenGraph(Vec<String>),
    Focus(Box<TerminalObs>),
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
            layout: ViewLayout::List,
            lanes: lanes::Lanes::default(),
            tree_open: true,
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
        self.load_lanes();
    }

    /// Hand the lanes layout the events of the current snapshot. Only when the
    /// lanes are showing: the list layout leaves them with the snapshot, so a
    /// refresh while it is showing costs the lanes nothing.
    fn load_lanes(&mut self) {
        if self.showing_lanes()
            && let Some(data) = self.overview.lanes.take()
        {
            self.lanes.replace(data);
        }
    }

    /// The selectable rows, in the order they are drawn. The lanes are drawn
    /// by dependency depth and start time, which is not the record's order.
    fn keys(&self) -> Vec<String> {
        match self.overview.mode {
            OverviewMode::Workflow => {
                let stages = &self.overview.stages;
                if self.showing_lanes() {
                    self.lanes
                        .lane_order(stages)
                        .iter()
                        .map(|&i| stage_key(&stages[i]))
                        .collect()
                } else {
                    stages.iter().map(stage_key).collect()
                }
            }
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
            KeyCode::Tab | KeyCode::BackTab => {
                self.toggle_layout();
                Action::None
            }
            KeyCode::Left | KeyCode::Char('h') if self.showing_lanes() => {
                self.lanes.step(-1);
                Action::None
            }
            KeyCode::Right | KeyCode::Char('l') if self.showing_lanes() => {
                self.lanes.step(1);
                Action::None
            }
            KeyCode::Home if self.showing_lanes() => {
                if let Some(start) = self.lanes.span().map(|(start, _)| start) {
                    self.lanes.seek(start);
                }
                Action::None
            }
            KeyCode::End | KeyCode::Char('L') if self.showing_lanes() => {
                self.lanes.go_live();
                Action::None
            }
            KeyCode::Char(' ') if self.showing_lanes() => {
                self.lanes.toggle_pause();
                Action::None
            }
            KeyCode::Char('[') if self.showing_lanes() => {
                self.lanes.seek_prompt(false);
                Action::None
            }
            KeyCode::Char(']') if self.showing_lanes() => {
                self.lanes.seek_prompt(true);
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
            KeyCode::Char('t') | KeyCode::Char('T') => {
                self.tree_open = !self.tree_open;
                Action::None
            }
            KeyCode::Char('r') | KeyCode::Char('R') => Action::Refresh,
            KeyCode::Char('f') | KeyCode::Char('F') => match self.selected_terminal() {
                Some(terminal) => Action::Focus(Box::new(terminal.clone())),
                None => {
                    self.message = Some(
                        "no explicit terminal association for this row; nothing was focused"
                            .to_string(),
                    );
                    Action::None
                }
            },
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
        if self.showing_lanes() {
            self.draw_lanes(frame, body);
        } else {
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
        }
        self.draw_footer(frame, foot);
        if self.help {
            self.draw_help(frame, area);
        }
    }

    /// Lanes are drawn only for a workflow: with no stages there is nothing
    /// to put in lanes, and the view never infers them.
    fn showing_lanes(&self) -> bool {
        self.layout == ViewLayout::Lanes && self.overview.mode == OverviewMode::Workflow
    }

    fn toggle_layout(&mut self) {
        if self.overview.mode == OverviewMode::Agents {
            self.message = Some(
                "lanes need a workflow record or a Beads run; stages are not inferred".to_string(),
            );
            return;
        }
        self.layout = match self.layout {
            ViewLayout::List => ViewLayout::Lanes,
            ViewLayout::Lanes => ViewLayout::List,
        };
        self.message = None;
        self.detail_scroll = 0;
        self.load_lanes();
    }

    fn draw_lanes(&mut self, frame: &mut Frame, area: Rect) {
        let label_width = (usize::from(area.width) / 3).clamp(26, 48);
        let track_width = usize::from(area.width.saturating_sub(label_width as u16 + 2));
        let lines = self.lane_lines(label_width, track_width);
        let inner_height = usize::from(area.height.saturating_sub(2));
        let header = lines
            .iter()
            .position(|(selected, _)| *selected)
            .unwrap_or(0);
        let top = header
            .saturating_sub(2)
            .saturating_add(usize::from(self.detail_scroll))
            .min(lines.len().saturating_sub(inner_height));
        let block = Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(MUTED))
            .title_top(Line::from(" lanes ").style(Style::default().fg(GOLD)));
        frame.render_widget(
            Paragraph::new(lines.into_iter().map(|(_, line)| line).collect::<Vec<_>>())
                .block(block)
                .scroll((top as u16, 0)),
            area,
        );
    }

    /// One lane per stage: a header with the recorded outcome and the counts
    /// at the playhead, then a row for each agent that exists at the playhead.
    fn lane_lines(&mut self, label_width: usize, track_width: usize) -> Vec<(bool, Line<'static>)> {
        let Self {
            overview,
            lanes,
            selected,
            ..
        } = self;
        let track = lanes
            .span()
            .map(|(start, end)| Track::new(start, end, track_width));
        let drawn = lanes.drawn_cursor();
        let mut out = vec![(false, ruler(label_width, track.as_ref(), drawn, lanes))];
        for index in lanes.lane_order(&overview.stages) {
            let stage = &overview.stages[index];
            let is_selected = selected.as_deref() == Some(stage_key(stage).as_str());
            let (glyph, _) = outcome_mark(stage.status.as_deref());
            let mut header = format!(
                " {} {glyph} [{}] {}",
                if is_selected { "▸" } else { " " },
                stage.status.as_deref().unwrap_or("unknown"),
                stage.name
            );
            if stage.association.state != AssociationState::Linked {
                header.push_str(" · ");
                header.push_str(stage.association.state.label());
            }
            if stage.process.is_some() {
                header.push_str(" · process");
            }
            let model = stage
                .activity_session()
                .and_then(|session| lanes.model(session));
            if let Some(model) = &model {
                let mut agents = 0;
                let mut failed = 0;
                for id in model.spawn_order() {
                    let Some(agent) = model.agent(id) else {
                        continue;
                    };
                    if agent.kind == AgentKind::Group {
                        continue;
                    }
                    agents += 1;
                    failed += agent
                        .tool_calls()
                        .filter(|call| call.state == ToolState::Err)
                        .count();
                }
                let agents_plural = if agents == 1 { "" } else { "s" };
                let tools = model.tool_count();
                let tools_plural = if tools == 1 { "" } else { "s" };
                header.push_str(&format!(
                    " · {agents} agent{agents_plural} · {tools} tool{tools_plural}"
                ));
                if failed > 0 {
                    header.push_str(&format!(" · {failed} failed"));
                }
            }
            out.push((
                is_selected,
                Line::from(Span::styled(
                    truncate(&header, label_width),
                    if is_selected {
                        Style::default().fg(GOLD).add_modifier(Modifier::BOLD)
                    } else {
                        Style::default().fg(TEXT)
                    },
                )),
            ));
            let Some(model) = model else {
                let note = if stage.process.is_some() {
                    "   a process keeps its recorded outcome and has no agent session"
                } else {
                    "   no activity borrowed"
                };
                out.push((false, muted(note)));
                continue;
            };
            let agents: Vec<&str> = model
                .spawn_order()
                .filter(|id| {
                    model
                        .agent(id)
                        .is_some_and(|agent| agent.kind != AgentKind::Group)
                })
                .collect();
            for id in agents.iter().take(MAX_LANE_AGENTS) {
                let agent = model.agent(id).expect("filtered to existing agents");
                out.push((
                    false,
                    agent_line(agent, id, label_width, track.as_ref(), drawn),
                ));
            }
            if agents.len() > MAX_LANE_AGENTS {
                out.push((
                    false,
                    muted(&format!(
                        "   {} more agents",
                        agents.len() - MAX_LANE_AGENTS
                    )),
                ));
            }
        }
        out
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
                    out.push(Entry::plain(" no stages in this workflow record", MUTED));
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
                    let mut text = format!(
                        "{indent}{glyph} {}  [{}]  {assigned}  {activity}",
                        stage.name,
                        stage.status.as_deref().unwrap_or("unknown")
                    );
                    let signals = stage_signals(stage);
                    if !signals.is_empty() {
                        text.push_str("  ");
                        text.push_str(&signals);
                    }
                    let bold = if selected {
                        Modifier::BOLD
                    } else {
                        Modifier::empty()
                    };
                    let style = if selected {
                        Style::default().fg(GOLD).add_modifier(bold)
                    } else {
                        Style::default().fg(colour)
                    };
                    // The deadline ends the row in its own span. Its width is
                    // measured first, so a passed one is marked in red and
                    // never cut; the body loses the room instead.
                    let deadline = stage.deadline_in(chrono::Utc::now()).map(|d| {
                        let (word, mark) = match d {
                            Deadline::Due(left) => (format!("due in {left}"), colour),
                            Deadline::Passed(ago) => (format!("overdue {ago}"), RED),
                        };
                        (format!("  {word}"), mark)
                    });
                    let room = self
                        .list_width()
                        .saturating_sub(deadline.as_ref().map_or(0, |d| d.0.width()));
                    let mut spans = vec![Span::styled(truncate(&text, room), style)];
                    if let Some((text, mark)) = deadline {
                        spans.push(Span::styled(
                            text,
                            Style::default().fg(mark).add_modifier(bold),
                        ));
                    }
                    out.push(Entry {
                        key: Some(key),
                        line: Line::from(spans),
                    });
                    if self.tree_open
                        && let Some(activity) = &stage.activity
                    {
                        let tree = activity.agent_tree();
                        for (agent, depth) in tree.iter().take(TREE_ROWS) {
                            let (_, colour) = agent_mark(agent.status);
                            out.push(Entry::under(stage.depth + depth + 1, agent, colour));
                        }
                        if let Some(hidden) = tree.len().checked_sub(TREE_ROWS).filter(|n| *n > 0) {
                            out.push(Entry::plain(
                                &format!(
                                    "{}… {hidden} more agent(s) in the detail pane",
                                    "  ".repeat(stage.depth + 1)
                                ),
                                MUTED,
                            ));
                        }
                    }
                }
            }
            OverviewMode::Agents => {
                if self.overview.groups.is_empty() {
                    out.push(Entry::plain(" no Herdr terminals found", MUTED));
                }
                for group in &self.overview.groups {
                    out.push(Entry::plain(&format!(" {} ", group.place), MUTED));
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
        let (hidden, rows) = self.detail_window(area.height);
        let (lines, scroll) = if self.overview.mode == OverviewMode::Workflow {
            let (lines, skipped) = self.stage_detail(hidden, rows);
            // `skipped` never exceeds `hidden`, which came from the scroll.
            (lines, self.detail_scroll.saturating_sub(skipped as u16))
        } else {
            (self.agent_detail(), self.detail_scroll)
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
                .scroll((scroll, 0)),
            area,
        );
    }

    /// The agent rows to build: how many of the stage's own lines are scrolled
    /// past, and how many rows the pane holds.
    fn detail_window(&self, height: u16) -> (usize, usize) {
        // Error rows above the stage's rows, and the blank line after them.
        let lead = match self.overview.errors.len() {
            0 => 0,
            errors => u16::try_from(errors + 1).unwrap_or(u16::MAX),
        };
        (
            usize::from(self.detail_scroll.saturating_sub(lead)),
            usize::from(height.saturating_sub(2)),
        )
    }

    /// The stage's rows, holding only the agent rows that can be on screen
    /// once `hidden` of its lines are scrolled past. Returns how many agent
    /// rows were left out above them, so the caller scrolls by that much less.
    fn stage_detail(&self, hidden: usize, height: usize) -> (Vec<Line<'static>>, usize) {
        let Some(stage) = self.selected_stage() else {
            return (vec![Line::from("select a stage")], 0);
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
        if let Some(deadline) = stage.deadline_in(chrono::Utc::now()) {
            let (text, colour) = match deadline {
                Deadline::Due(left) => (format!("in {left}"), TEXT),
                Deadline::Passed(ago) => (format!("passed {ago} ago"), RED),
            };
            out.push(row_in("deadline", &text, colour));
        }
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
        let mut skipped = 0;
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
            let tree = activity.agent_tree();
            if !tree.is_empty() {
                out.push(section("agents"));
                skipped = hidden.saturating_sub(out.len()).min(tree.len());
                for (agent, depth) in tree.iter().skip(skipped).take(height) {
                    let (glyph, colour) = agent_mark(agent.status);
                    let label = format!(
                        " {}{glyph} {:<14}  ",
                        "  ".repeat((*depth).min(AGENT_INDENT_MAX)),
                        truncate(agent_name(agent), 28)
                    );
                    out.push(Line::from(vec![
                        Span::styled(label, Style::default().fg(colour)),
                        Span::styled(agent_facts(agent), Style::default().fg(TEXT)),
                    ]));
                }
            }
        } else if stage.association.state == AssociationState::Linked {
            out.push(row("activity", "no activity read from the session"));
        }
        if !stage.depends_on.is_empty() {
            out.push(row("depends on", &stage.depends_on.join(", ")));
        }
        if !stage.waiting_on.is_empty() {
            let names: Vec<String> = stage
                .waiting_on
                .iter()
                .map(|(id, status)| match status {
                    Some(status) => format!("{id} ({status})"),
                    None => id.clone(),
                })
                .collect();
            out.push(row("waiting on", &names.join(", ")));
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
        (out, skipped)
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
            if self.showing_lanes() {
                " tab list · h/l or arrows scrub · space pause · [ ] prompt era · end live · j/k lane · f focus · g graph · r refresh · ? help · q quit "
                    .to_string()
            } else {
                " j/k move · tab lanes · t agent rows · f focus terminal · g open session graph · r refresh · ? help · q quit "
                    .to_string()
            }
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
        let h = area.height.min(21);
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
                " tab        switch between the list and the lanes layouts",
                Style::default().fg(TEXT),
            )),
            Line::from(Span::styled(
                " arrows     in lanes: scrub. Space pauses, [ and ] step between prompts, end returns to live.",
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
                " t          show or hide each stage's agent rows",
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
    fn plain(text: &str, colour: Color) -> Self {
        Entry {
            key: None,
            line: Line::from(Span::styled(text.to_string(), Style::default().fg(colour))),
        }
    }

    /// One agent of a stage's tree, indented once per level below the stage.
    fn under(level: usize, agent: &AgentActivity, colour: Color) -> Self {
        let (glyph, _) = agent_mark(agent.status);
        let mut fields = vec![
            truncate(agent_name(agent), 32),
            agent.status.to_string(),
            agent_tools(agent),
        ];
        if agent.last_activity.is_some() {
            fields.push(format!("silent {}", silence(agent)));
        }
        let text = format!("{}{glyph} {}", "  ".repeat(level), fields.join("  "));
        Entry::plain(&text, colour)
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

/// The status glyph and colour of an agent, from its status word.
fn agent_mark(status: &str) -> (char, Color) {
    match status {
        "active" | "running" => ('●', GREEN),
        "idle" => ('◌', MUTED),
        "done" => ('✓', TEXT),
        "failed" => ('✗', RED),
        "stopped" => ('■', MUTED),
        _ => ('?', MUTED),
    }
}

/// What to call an agent: its task, else its type, else its kind.
fn agent_name(agent: &AgentActivity) -> &str {
    agent
        .description
        .as_deref()
        .or(agent.agent_type.as_deref())
        .unwrap_or(agent.kind)
}

fn agent_tools(agent: &AgentActivity) -> String {
    match (&agent.tool, agent.tool_state) {
        (Some(tool), Some(state)) => format!("{tool} ({state}) ×{}", agent.tool_count),
        _ => "no tools".to_string(),
    }
}

/// How long the agent has gone without a record of its own.
fn silence(agent: &AgentActivity) -> String {
    let secs = agent
        .last_activity
        .map_or(0, |ts| (chrono::Utc::now() - ts).num_seconds().max(0));
    format_elapsed(secs)
}

fn agent_facts(agent: &AgentActivity) -> String {
    let mut facts = vec![agent.status.to_string()];
    if let Some(agent_type) = &agent.agent_type
        && agent_type != agent_name(agent)
    {
        facts.push(agent_type.clone());
    }
    if let Some(model) = &agent.model {
        facts.push(model.clone());
    }
    facts.push(agent_tools(agent));
    if agent.output_tokens > 0 {
        facts.push(format!("{} output tokens", agent.output_tokens));
    }
    if agent.last_activity.is_some() {
        facts.push(format!("silent {}", silence(agent)));
    }
    facts.join(" · ")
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
    row_in(label, value, TEXT)
}

/// A labelled value in the colour its meaning calls for.
fn row_in(label: &str, value: &str, colour: Color) -> Line<'static> {
    Line::from(vec![
        Span::styled(format!(" {label:<16}"), Style::default().fg(MUTED)),
        Span::styled(value.to_string(), Style::default().fg(colour)),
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

/// The first line of untrusted display text, with newlines gone.
fn one_line(text: &str) -> String {
    text.lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or("")
        .to_string()
}

fn clock_text(ts: Option<chrono::DateTime<chrono::Utc>>, dated: bool) -> String {
    let Some(ts) = ts else {
        return "-".to_string();
    };
    let local = ts.with_timezone(&chrono::Local);
    if dated {
        local.format("%m-%d %H:%M").to_string()
    } else {
        local.format("%H:%M:%S").to_string()
    }
}

fn muted(text: &str) -> Line<'static> {
    Line::from(Span::styled(text.to_string(), Style::default().fg(MUTED)))
}

/// The line above the lanes: where the run starts and ends, with a marker at
/// the playhead, and the instant the lanes are drawn as of.
fn ruler(
    label_width: usize,
    track: Option<&Track>,
    drawn: Option<chrono::DateTime<chrono::Utc>>,
    lanes: &lanes::Lanes,
) -> Line<'static> {
    let Some(track) = track else {
        return muted(" no session events read for this run yet");
    };
    let (start, end) = (track.start, track.end);
    let state = match (lanes.following(), lanes.paused()) {
        (true, false) => "live".to_string(),
        (true, true) => format!("paused {}", clock_text(drawn, false)),
        (false, _) => format!("as of {}", clock_text(drawn, false)),
    };
    let dated = end - start > chrono::Duration::hours(24);
    let start_text = clock_text(Some(start), dated);
    let end_text = clock_text(Some(end), dated);
    let gap = track
        .width
        .saturating_sub(start_text.len() + end_text.len());
    let mut text = format!("{start_text}{:gap$}{end_text}", "");
    // The marker goes in the gap between the two times, never over one.
    if let Some(column) = drawn.map(|ts| track.column(ts))
        && column < gap + start_text.len()
    {
        text.replace_range(column..column + 1, "▼");
    }
    Line::from(vec![
        Span::styled(
            truncate(
                &format!("{:<label_width$}", format!(" {state}")),
                label_width,
            ),
            Style::default().fg(GOLD),
        ),
        Span::styled(text, Style::default().fg(MUTED)),
    ])
}

/// One agent's row: who it is, then its tool calls as stretches of the track.
/// A call that ended well is green, a failed one red, one still running gold
/// with its head at the playhead.
fn agent_line(
    agent: &crate::state::session::AgentInfo,
    id: &str,
    label_width: usize,
    track: Option<&Track>,
    drawn: Option<chrono::DateTime<chrono::Utc>>,
) -> Line<'static> {
    let main = agent.kind == AgentKind::Main;
    let name = match (&agent.description, &agent.agent_type) {
        _ if main => "main".to_string(),
        (Some(text), _) => redact(&one_line(text)),
        (None, Some(text)) => redact(&one_line(text)),
        (None, None) => id.chars().take(8).collect(),
    };
    let name = truncate(
        &format!("{}{name}", if main { "  " } else { "  └ " }),
        label_width,
    );
    let label = truncate(&format!("{name:<label_width$}"), label_width);
    let mut spans = vec![Span::styled(label, Style::default().fg(MUTED))];
    let Some(track) = track.filter(|track| track.width > 0) else {
        return Line::from(spans);
    };
    let mut cells = vec![(char::from(b' '), TEXT); track.width];
    if let Some(until) = drawn {
        let mut calls = tool_spans(agent, until);
        // Failures are painted last so a later call never hides one.
        calls.sort_by_key(|span| span.state == ToolState::Err);
        for call in calls {
            let (glyph, colour) = match call.state {
                ToolState::Ok => ('█', RAN),
                ToolState::Err => ('×', RED),
                ToolState::Pending => ('█', GOLD),
            };
            let from = track.column(call.start);
            let to = track.column(call.end).max(from);
            for cell in &mut cells[from..=to] {
                *cell = (glyph, colour);
            }
            if call.state == ToolState::Pending {
                cells[to] = ('>', GOLD);
            }
        }
        let playhead = track.column(until);
        if cells[playhead].0 == ' ' {
            cells[playhead] = ('│', GOLD);
        }
    }
    let mut run = String::new();
    let mut current = cells[0];
    for &(glyph, colour) in &cells {
        if (glyph, colour) != current {
            spans.push(Span::styled(
                std::mem::take(&mut run),
                Style::default().fg(current.1),
            ));
            current = (glyph, colour);
        }
        run.push(glyph);
    }
    spans.push(Span::styled(run, Style::default().fg(current.1)));
    Line::from(spans)
}

/// What the row shows after the activity: the findings and blockers the run
/// recorded, and the dependencies still waited on. Nothing recorded, no count.
fn stage_signals(stage: &Stage) -> String {
    let mut parts = Vec::new();
    for (count, thing) in [
        (stage.findings.len(), "finding"),
        (stage.blockers.len(), "blocker"),
    ] {
        if count > 0 {
            parts.push(format!(
                "{count} {thing}{}",
                if count == 1 { "" } else { "s" }
            ));
        }
    }
    if !stage.waiting_on.is_empty() {
        let ids: Vec<&str> = stage.waiting_on.iter().map(|w| w.0.as_str()).collect();
        parts.push(format!("waiting on {}", ids.join(", ")));
    }
    parts.join("  ")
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
    match source::run(Command::new(program).args(args), source::COMMAND_TIMEOUT) {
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
    use crate::workflow::lanes::{LaneData, SessionEvents};
    use std::collections::BTreeMap;
    use std::sync::Barrier;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant;

    /// A load that records when each call started and ended, and the most
    /// calls that were in flight at once.
    #[derive(Default)]
    struct Recorder {
        calls: AtomicUsize,
        in_flight: AtomicUsize,
        peak: AtomicUsize,
        spans: Mutex<Vec<(Instant, Instant)>>,
        /// The first call waits at the gate when there is one.
        gate: Option<Barrier>,
        /// How long the first call sleeps when there is no gate.
        first_delay: Duration,
    }

    fn counting_load(
        recorder: Arc<Recorder>,
    ) -> impl Fn(&LoadOptions) -> Overview + Send + Sync + 'static {
        move |_: &LoadOptions| {
            let start = Instant::now();
            let live = recorder.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            recorder.peak.fetch_max(live, Ordering::SeqCst);
            if recorder.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                if let Some(gate) = &recorder.gate {
                    gate.wait();
                } else {
                    std::thread::sleep(recorder.first_delay);
                }
            }
            recorder.in_flight.fetch_sub(1, Ordering::SeqCst);
            recorder.spans.lock().unwrap().push((start, Instant::now()));
            Overview::empty(OverviewMode::Agents, "test")
        }
    }

    /// Waits for a held load, presses `r` while it is held, then lets it
    /// finish and takes the first snapshot.
    async fn press_r_during_a_held_load(
        recorder: &Arc<Recorder>,
        manual: &mpsc::UnboundedSender<()>,
        rx: &mut mpsc::Receiver<Update>,
    ) {
        until(|| recorder.in_flight.load(Ordering::SeqCst) == 1).await;
        manual.send(()).unwrap();
        let gate = Arc::clone(recorder);
        std::thread::spawn(move || gate.gate.as_ref().unwrap().wait());
        assert!(matches!(rx.recv().await, Some(Update::Snapshot(_))));
    }

    fn start(
        period: Duration,
        recorder: Arc<Recorder>,
    ) -> (mpsc::UnboundedSender<()>, mpsc::Receiver<Update>) {
        let (tx, rx) = mpsc::channel(2);
        let (manual, manual_rx) = mpsc::unbounded_channel();
        tokio::spawn(refresh_loop(
            LoadOptions::default(),
            period,
            manual_rx,
            tx,
            counting_load(recorder),
        ));
        (manual, rx)
    }

    async fn until(mut condition: impl FnMut() -> bool) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !condition() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the condition was never met");
    }

    #[tokio::test]
    async fn a_manual_refresh_during_a_load_is_dropped() {
        let recorder = Arc::new(Recorder {
            gate: Some(Barrier::new(2)),
            ..Default::default()
        });
        let (manual, mut rx) = start(Duration::from_secs(3600), Arc::clone(&recorder));
        manual.send(()).unwrap();
        press_r_during_a_held_load(&recorder, &manual, &mut rx).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(recorder.calls.load(Ordering::SeqCst), 1);
        assert_eq!(recorder.peak.load(Ordering::SeqCst), 1);

        // Idle again, `r` loads.
        manual.send(()).unwrap();
        assert!(matches!(rx.recv().await, Some(Update::Snapshot(_))));
        assert_eq!(recorder.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_manual_refresh_during_a_timer_refresh_is_dropped() {
        // A 20 ms period, so the held first load is the timer's.
        let recorder = Arc::new(Recorder {
            gate: Some(Barrier::new(2)),
            ..Default::default()
        });
        let (manual, mut rx) = start(Duration::from_millis(20), Arc::clone(&recorder));
        press_r_during_a_held_load(&recorder, &manual, &mut rx).await;
        for _ in 0..3 {
            assert!(matches!(rx.recv().await, Some(Update::Snapshot(_))));
        }
        assert_eq!(recorder.peak.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_slow_load_does_not_burst_missed_timer_refreshes() {
        let period = Duration::from_millis(40);
        let recorder = Arc::new(Recorder {
            first_delay: Duration::from_millis(150),
            ..Default::default()
        });
        let (_manual, mut rx) = start(period, Arc::clone(&recorder));
        // Keep taking snapshots so the loop is never held up by a full channel.
        while recorder.spans.lock().unwrap().len() < 4 {
            tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .expect("the refresh loop stalled")
                .expect("the refresh loop ended");
        }
        let spans = recorder.spans.lock().unwrap().clone();
        // The tick that fell due during the slow load runs straight after it.
        // Every later one waits for its own turn instead of bursting.
        for pair in spans.windows(2).skip(1) {
            assert!(pair[1].0 - pair[0].1 >= period / 2, "{spans:?}");
        }
    }

    #[tokio::test]
    async fn a_panicking_load_is_reported_and_refresh_carries_on() {
        let calls = Arc::new(AtomicUsize::new(0));
        let load = {
            let calls = Arc::clone(&calls);
            move |_: &LoadOptions| {
                if calls.fetch_add(1, Ordering::SeqCst) == 1 {
                    panic!("the load failed");
                }
                Overview::empty(OverviewMode::Agents, "test")
            }
        };
        let (tx, mut rx) = mpsc::channel(2);
        let (manual, manual_rx) = mpsc::unbounded_channel();
        tokio::spawn(refresh_loop(
            LoadOptions::default(),
            Duration::from_secs(3600),
            manual_rx,
            tx,
            load,
        ));

        manual.send(()).unwrap();
        assert!(matches!(rx.recv().await, Some(Update::Snapshot(_))));
        manual.send(()).unwrap();
        match rx.recv().await {
            Some(Update::Message(message)) => assert!(message.contains("refresh failed")),
            other => panic!("expected a failure message, got {other:?}"),
        }
        // The loop is still alive, so `r` still works.
        manual.send(()).unwrap();
        assert!(matches!(rx.recv().await, Some(Update::Snapshot(_))));
    }
    /// A workflow with one stage that borrows the session `events` describes.
    fn workflow_with(events: Vec<SessionEvents>) -> Overview {
        let activity = Activity {
            provider: Some("claude".into()),
            ..Default::default()
        };
        let record = WorkflowRecord {
            stages: vec![RecordStage {
                id: "s".into(),
                name: Some("s".into()),
                session: Some(events[0].session.clone()),
                ..Default::default()
            }],
            ..Default::default()
        };
        let activities = BTreeMap::from([(events[0].session.clone(), activity)]);
        let mut out = from_record(&record, &[], &activities, Vec::new(), Vec::new());
        out.lanes = Some(LaneData::new(
            events.into_iter().map(|e| (e.session.clone(), e)).collect(),
        ));
        out
    }

    fn key(code: KeyCode) -> Event {
        Event::Key(crossterm::event::KeyEvent::new(code, KeyModifiers::NONE))
    }

    #[test]
    fn an_event_dated_ahead_of_the_viewer_does_not_break_the_lane() {
        use crate::fact::{Fact, FactKind};
        use crate::state::session::MAIN_ID;
        let now = chrono::Utc::now();
        let ev = |ts, kind| {
            crate::tailer::ReplayItem::at(
                Some(ts),
                vec![Fact {
                    agent: Some(MAIN_ID.into()),
                    ts: Some(ts),
                    kind,
                }],
            )
        };
        let events = SessionEvents::new(
            "skewed".into(),
            "claude".into(),
            vec![
                ev(
                    now - chrono::Duration::seconds(60),
                    FactKind::ToolStart {
                        call: "past".into(),
                        name: "Bash".into(),
                        summary: None,
                    },
                ),
                ev(
                    now + chrono::Duration::seconds(60),
                    FactKind::ToolStart {
                        call: "future".into(),
                        name: "Bash".into(),
                        summary: None,
                    },
                ),
            ],
        );
        let mut view = View::new(workflow_with(vec![events]));
        view.toggle_layout();
        let lines = view.lane_lines(60, 60);
        let headers: Vec<String> = lines
            .iter()
            .map(|(_, line)| line.to_string())
            .filter(|text| text.contains("tool"))
            .collect();
        assert_eq!(headers.len(), 1, "the lane has one header");
        assert!(
            headers[0].contains("1 tool"),
            "the lane shows the run as of now, without the event still to come: {}",
            headers[0]
        );
    }

    #[test]
    fn the_list_layout_leaves_the_lane_data_with_the_snapshot() {
        let mut view = View::new(workflow_with(vec![SessionEvents::new(
            "a".into(),
            "claude".into(),
            vec![],
        )]));
        // The list layout is showing: a refresh does no lanes work.
        view.replace(workflow_with(vec![SessionEvents::new(
            "b".into(),
            "claude".into(),
            vec![],
        )]));
        assert!(view.overview.lanes.is_some(), "left for the lanes layout");

        // Showing the lanes takes it, and a refresh while they show loads the
        // new events without keeping a second copy on the snapshot.
        view.toggle_layout();
        assert!(view.overview.lanes.is_none());
        assert!(view.lanes.model("b").is_some());
        view.replace(workflow_with(vec![SessionEvents::new(
            "c".into(),
            "claude".into(),
            vec![],
        )]));
        assert!(view.overview.lanes.is_none());
        assert!(view.lanes.model("c").is_some());
    }

    #[test]
    fn j_and_k_move_between_lanes_in_the_order_they_are_drawn() {
        let stage = |id: &str, depends_on: &[&str]| RecordStage {
            id: id.into(),
            name: Some(id.into()),
            depends_on: depends_on.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        };
        let mut late = stage("late", &[]);
        late.started_at = Some("2026-12-05T10:00:00Z".into());
        let mut early = stage("early", &[]);
        early.started_at = Some("2026-12-05T09:00:00Z".into());
        // Row order: late, early, child. Lane order: early, late, child.
        let record = WorkflowRecord {
            stages: vec![late, early, stage("child", &["late"])],
            ..Default::default()
        };
        let mut view = View::new(from_record(
            &record,
            &[],
            &BTreeMap::new(),
            Vec::new(),
            Vec::new(),
        ));
        view.toggle_layout();
        assert_eq!(view.selected.as_deref(), Some("stage:late"));

        view.handle(key(KeyCode::Char('j')));
        assert_eq!(
            view.selected.as_deref(),
            Some("stage:child"),
            "one lane down"
        );
        view.handle(key(KeyCode::Char('k')));
        assert_eq!(view.selected.as_deref(), Some("stage:late"), "one lane up");
        view.handle(key(KeyCode::Char('k')));
        assert_eq!(
            view.selected.as_deref(),
            Some("stage:early"),
            "the top lane"
        );

        // The list layout still moves in row order.
        view.toggle_layout();
        view.handle(key(KeyCode::Char('k')));
        assert_eq!(view.selected.as_deref(), Some("stage:late"));
    }

    fn text(line: &Line<'static>) -> String {
        line.spans.iter().map(|s| s.content.as_ref()).collect()
    }

    fn agent(id: &str, parent: Option<&str>, status: &'static str) -> AgentActivity {
        AgentActivity {
            id: id.to_string(),
            parent: parent.map(str::to_string),
            kind: "subagent",
            agent_type: Some("Explore".to_string()),
            description: Some(id.to_string()),
            status,
            tool: Some("Read".to_string()),
            tool_state: Some("ok"),
            tool_count: 2,
            last_activity: Some(chrono::Utc::now()),
            ..Default::default()
        }
    }

    fn stage(activity: Option<Activity>) -> Stage {
        Stage {
            id: "build".into(),
            name: "Build".into(),
            status: Some("open".into()),
            depends_on: Vec::new(),
            agent: None,
            process: None,
            provider: None,
            model: None,
            session: None,
            terminal: None,
            pane: None,
            task: None,
            findings: Vec::new(),
            blockers: Vec::new(),
            reference: None,
            elapsed: None,
            started_at: None,
            deadline: None,
            waiting_on: Vec::new(),
            association: Association::default(),
            activity,
            source: StageSource::Record,
            depth: 0,
        }
    }

    fn stage_view(stage: Stage) -> View {
        let mut overview = Overview::empty(OverviewMode::Workflow, "test");
        overview.stages.push(stage);
        View::new(overview)
    }

    fn tree_view(depth: usize, agents: Vec<AgentActivity>) -> View {
        let mut view = stage_view(stage(Some(Activity {
            agents,
            ..Default::default()
        })));
        view.overview.stages[0].depth = depth;
        view
    }

    /// Every list row with the key that selects it, or `None` for a sub-row.
    fn rows(view: &View) -> Vec<(Option<String>, String)> {
        view.entries()
            .into_iter()
            .map(|e| (e.key, text(&e.line)))
            .collect()
    }

    #[test]
    fn agent_rows_sit_under_their_stage_in_tree_order() {
        let view = tree_view(
            0,
            vec![
                agent("main", None, "active"),
                agent("b", Some("main"), "running"),
                agent("b1", Some("b"), "done"),
            ],
        );
        let shown = rows(&view);
        assert_eq!(shown.len(), 4);
        assert_eq!(shown[0].0.as_deref(), Some("stage:build"));
        for (row, level) in shown[1..].iter().zip(1..) {
            assert_eq!(row.0, None);
            assert!(row.1.starts_with(&" ".repeat(level * 2)), "{row:?}");
        }
        assert!(
            shown[2].1.contains("● b  running  Read (ok) ×2  silent "),
            "{shown:?}"
        );
        assert!(shown[3].1.contains("✓ b1  done"), "{shown:?}");
    }

    #[test]
    fn an_agent_with_no_recorded_activity_shows_no_silence() {
        let mut unknown = agent("main", None, "done");
        unknown.last_activity = None;
        let shown = rows(&tree_view(0, vec![unknown]));
        assert!(shown[1].1.ends_with("done  Read (ok) ×2"), "{shown:?}");
    }

    #[test]
    fn agent_rows_are_capped_and_t_hides_them() {
        let agents: Vec<_> = (0..9)
            .map(|i| agent(&format!("a{i}"), None, "done"))
            .collect();
        let mut view = tree_view(0, agents);
        let shown = rows(&view);
        assert_eq!(shown.len(), 1 + TREE_ROWS + 1);
        assert!(
            shown.last().unwrap().1.contains("… 3 more agent(s)"),
            "{shown:?}"
        );

        // The detail pane holds every agent.
        let detail: Vec<String> = view
            .stage_detail(0, usize::MAX)
            .0
            .iter()
            .map(text)
            .collect();
        assert!(detail.contains(&" agents".to_string()), "{detail:?}");
        assert_eq!(
            detail.iter().filter(|l| l.contains("✓ a")).count(),
            9,
            "{detail:?}"
        );

        let toggle = Event::Key(crossterm::event::KeyEvent::new(
            KeyCode::Char('t'),
            KeyModifiers::NONE,
        ));
        view.handle(toggle.clone());
        assert_eq!(rows(&view).len(), 1);
        view.handle(toggle);
        assert_eq!(rows(&view).len(), 1 + TREE_ROWS + 1);
    }

    /// A chain `a0 <- a1 <- ...`, each agent the child of the one before.
    fn chain(count: usize) -> Vec<AgentActivity> {
        let names: Vec<String> = (0..count).map(|i| format!("a{i}")).collect();
        (0..count)
            .map(|i| {
                agent(
                    &names[i],
                    i.checked_sub(1).map(|p| names[p].as_str()),
                    "done",
                )
            })
            .collect()
    }

    #[test]
    fn agent_rows_indent_under_a_nested_stage() {
        // Three levels: the stage's own depth, then one under the stage.
        let shown = rows(&tree_view(2, vec![agent("main", None, "done")]));
        assert!(shown[1].1.starts_with("      ✓ main"), "{shown:?}");
    }

    #[test]
    fn detail_rows_name_the_model_and_output_tokens() {
        let mut rich = agent("main", None, "done");
        rich.model = Some("m9".to_string());
        rich.output_tokens = 512;
        let (lines, _) = tree_view(0, vec![rich]).stage_detail(0, usize::MAX);
        let detail: Vec<String> = lines.iter().map(text).collect();
        assert!(
            detail
                .iter()
                .any(|l| l.contains("m9") && l.contains("512 output tokens")),
            "{detail:?}"
        );
    }

    #[test]
    fn detail_builds_only_the_agent_rows_near_the_scroll() {
        let view = tree_view(0, chain(300));
        let full: Vec<String> = view
            .stage_detail(0, usize::MAX)
            .0
            .iter()
            .map(text)
            .collect();
        // The rows above the agents: heading, outcome, association, activity.
        let head = full.iter().position(|l| l.contains("✓ a")).unwrap();

        let (lines, skipped) = view.stage_detail(head + 120, 10);
        let shown: Vec<String> = lines
            .iter()
            .map(text)
            .filter(|l| l.contains("✓ a"))
            .collect();
        assert_eq!(skipped, 120);
        assert_eq!(shown.len(), 10, "{shown:?}");
        assert!(shown[0].contains("✓ a120 "), "{shown:?}");
        assert!(shown[9].contains("✓ a129 "), "{shown:?}");

        // Scrolled past the header only, the tree still starts at its root.
        assert_eq!(view.stage_detail(head - 1, 10).1, 0);

        // Past the last agent the rows that follow the tree are still there.
        let (lines, skipped) = view.stage_detail(head + 300, 10);
        assert_eq!(skipped, 300);
        assert!(
            lines.iter().map(text).any(|l| l.contains("Enter/click")),
            "{lines:?}"
        );
    }

    #[test]
    fn deep_agents_stop_indenting_at_the_widest_level() {
        let last = AGENT_INDENT_MAX + 19;
        let (lines, _) = tree_view(0, chain(last + 1)).stage_detail(0, usize::MAX);
        let deepest = lines
            .iter()
            .map(text)
            .find(|l| l.contains(&format!("✓ a{last} ")))
            .unwrap();
        assert_eq!(
            deepest.len() - deepest.trim_start().len(),
            1 + 2 * AGENT_INDENT_MAX,
            "{deepest:?}"
        );
    }

    #[test]
    fn the_detail_scroll_counts_only_the_rows_that_are_there() {
        let mut view = tree_view(0, vec![agent("main", None, "done")]);
        assert_eq!(view.detail_window(20), (0, 18));
        view.detail_scroll = 5;
        assert_eq!(view.detail_window(20), (5, 18));
        // One error and the blank line after it scroll before the stage.
        view.overview.errors = vec!["session a: unreadable".to_string()];
        assert_eq!(view.detail_window(20), (3, 18));
    }

    #[test]
    fn a_row_counts_what_the_run_recorded_and_names_what_it_waits_on() {
        let mut stage = stage(None);
        stage.findings = vec!["one".into(), "two".into()];
        stage.blockers = vec!["three".into()];
        stage.waiting_on = vec![("review".into(), Some("open".into()))];
        let (_, row) = rows(&stage_view(stage)).remove(0);
        assert!(
            row.ends_with("  -  -  2 findings  1 blocker  waiting on review"),
            "{row}"
        );
    }

    #[test]
    fn a_stage_with_nothing_recorded_shows_no_count() {
        let (_, row) = rows(&stage_view(stage(None))).remove(0);
        for word in ["finding", "blocker", "waiting", "due", "overdue"] {
            assert!(!row.contains(word), "{row}");
        }
    }

    #[test]
    fn a_passed_deadline_is_marked_in_red_and_one_still_ahead_is_not() {
        let mut passed = stage(None);
        passed.deadline = Some(chrono::Utc::now() - chrono::Duration::hours(2));
        let line = stage_view(passed).entries().remove(0).line;
        let mark = line.spans.last().unwrap();
        assert!(mark.content.contains("overdue"), "{}", text(&line));
        assert_eq!(mark.style.fg, Some(RED));

        let mut ahead = stage(None);
        ahead.deadline = Some(chrono::Utc::now() + chrono::Duration::hours(2));
        let line = stage_view(ahead).entries().remove(0).line;
        let mark = line.spans.last().unwrap();
        assert!(mark.content.contains("due in"), "{}", text(&line));
        assert_eq!(mark.style.fg, Some(TEXT));
    }

    #[test]
    fn the_detail_names_the_deadline_and_each_dependency_waited_on() {
        let mut stage = stage(None);
        stage.deadline = Some(chrono::Utc::now() - chrono::Duration::hours(1));
        stage.waiting_on = vec![
            ("review".into(), Some("open".into())),
            ("gone".into(), None),
        ];
        let (lines, _) = stage_view(stage).stage_detail(0, usize::MAX);
        let detail: Vec<String> = lines.iter().map(text).collect();
        assert!(
            detail
                .iter()
                .any(|l| l.contains("deadline") && l.contains("passed")),
            "{detail:?}"
        );
        assert!(
            detail.iter().any(|l| l.contains("waiting on")
                && l.contains("review (open)")
                && l.ends_with("gone")),
            "{detail:?}"
        );
    }

    #[test]
    fn the_row_keeps_outcome_and_live_activity_apart() {
        let mut stage = stage(Some(Activity {
            state: Some("running".into()),
            ..Default::default()
        }));
        stage.status = Some("closed".into());
        let (_, row) = rows(&stage_view(stage)).remove(0);
        assert!(row.starts_with("✓ Build  [closed]  -  running"), "{row}");
    }
}
