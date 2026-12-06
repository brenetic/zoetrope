//! Lanes: every stage of one run on a shared time axis.
//!
//! The merged clock is a timestamp, never an item index. Each session the run
//! names is loaded as its own dated, ordered event stream, exactly as the
//! session graph loads it. The playhead is one instant on the union of those
//! streams, and a session's state at that instant is the fold of its own items
//! dated at or before it. That is the prefix rule the session graph uses, so a
//! seek here lands on the state the session graph would show for the same
//! instant, and the fold is a pure function of the facts seen, so the result is
//! the same whichever direction the playhead arrived from.
//!
//! A refresh reloads the streams. Because the playhead is a timestamp, a parked
//! playhead keeps its instant across a reload even when the reload re-dates or
//! re-sorts items.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};

use crate::fact::FactKind;
use crate::state::Timeline;
use crate::state::session::{AgentInfo, MAIN_ID, SessionModel, ToolState};
use crate::tailer::ReplayItem;

use super::model::Stage;

/// Items folded between two rungs of a session's ladder. A backward seek
/// re-folds at most this many items of that session.
const STRIDE: usize = 1024;

/// A run counts as live at its edge while its newest event is this recent.
const LIVE_WINDOW_SECS: i64 = 120;

/// One session's events, dated and ordered as the session graph orders them.
#[derive(Clone)]
pub struct SessionEvents {
    pub session: String,
    pub provider: String,
    pub items: Vec<ReplayItem>,
    /// Fold state after every `STRIDE` items. Cloning a rung is O(1).
    rungs: Vec<SessionModel>,
    /// The fold of every item, before liveness is derived.
    whole: SessionModel,
}

impl std::fmt::Debug for SessionEvents {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionEvents")
            .field("session", &self.session)
            .field("provider", &self.provider)
            .field("items", &self.items.len())
            .field("rungs", &self.rungs.len())
            .finish()
    }
}

impl SessionEvents {
    /// Fold every item once and take a rung as the fold goes, so no seek ever
    /// folds a whole session on the UI thread.
    pub fn new(session: String, provider: String, items: Vec<ReplayItem>) -> Self {
        let mut model = SessionModel::new(session.clone());
        let mut rungs = Vec::new();
        for (i, item) in items.iter().enumerate() {
            for fact in &item.facts {
                model.apply_fact(fact);
            }
            if (i + 1) % STRIDE == 0 {
                rungs.push(model.clone());
            }
        }
        SessionEvents {
            session,
            provider,
            items,
            rungs,
            whole: model,
        }
    }

    /// How many leading items are due at `cursor`. Undated items sort first and
    /// are always due, as in the session graph.
    fn due(&self, cursor: Option<DateTime<Utc>>) -> usize {
        self.items
            .partition_point(|item| item.ts().is_none_or(|t| cursor.is_some_and(|c| t <= c)))
    }

    /// The fold of the first `due` items, from the newest rung at or below it.
    fn fold(&self, due: usize) -> SessionModel {
        // Rung `r` holds the first `(r + 1) * STRIDE` items, so the fold
        // resumes after them.
        let (mut model, from) = match (due / STRIDE).checked_sub(1) {
            Some(r) => (self.rungs[r].clone(), (r + 1) * STRIDE),
            None => (SessionModel::new(self.session.clone()), 0),
        };
        for item in &self.items[from..due] {
            for fact in &item.facts {
                model.apply_fact(fact);
            }
        }
        model
    }

    /// The model with liveness judged against `now`, as the session graph
    /// derives it after a fold. Liveness settles each child first, so that a
    /// workflow group then rolls up from the status its children end the
    /// refresh with.
    pub(crate) fn settled(mut model: SessionModel, now: Option<DateTime<Utc>>) -> SessionModel {
        model.recompute_liveness(now);
        model.recompute_group_status();
        model
    }

    /// The session as it stands with every event folded. `now` is the clock
    /// liveness is judged against.
    pub fn whole_at(&self, now: Option<DateTime<Utc>>) -> SessionModel {
        Self::settled(self.whole.clone(), now)
    }
}

/// Everything the lanes layout reads: every session's events, the clock built
/// from all of them, and the prompt eras. The loader assembles it off the UI
/// thread, and the lanes layout takes it from the overview when it loads a
/// snapshot.
#[derive(Clone, Debug, Default)]
pub struct LaneData {
    /// Every readable session's events, keyed by session id.
    pub events: BTreeMap<String, SessionEvents>,
    /// One item per event of every session, ordered by its own timestamp.
    merged: Vec<ReplayItem>,
    /// Instants of the human prompts on any session's main thread, sorted.
    eras: Vec<DateTime<Utc>>,
}

impl LaneData {
    /// Merge every session's events by their own timestamps. Sessions keep
    /// their file order when two events share a timestamp.
    pub fn new(events: BTreeMap<String, SessionEvents>) -> Self {
        let mut merged: Vec<ReplayItem> = events
            .values()
            .flat_map(|events| events.items.iter())
            .map(|item| ReplayItem::at(item.ts(), Vec::new()))
            .collect();
        merged.sort_by(|a, b| match (a.ts(), b.ts()) {
            (Some(x), Some(y)) => x.cmp(&y),
            (None, None) => std::cmp::Ordering::Equal,
            (None, _) => std::cmp::Ordering::Less,
            (_, None) => std::cmp::Ordering::Greater,
        });
        let mut eras: Vec<DateTime<Utc>> = events
            .values()
            .flat_map(|events| events.items.iter())
            .filter(|item| {
                item.any(|f| {
                    matches!(f.kind, FactKind::Prompt(_)) && f.agent.as_deref() == Some(MAIN_ID)
                })
            })
            .filter_map(|item| item.ts())
            .collect();
        eras.sort();
        LaneData {
            events,
            merged,
            eras,
        }
    }
}

/// The shared playhead over every session of a run, and the per-session folds
/// it selects.
#[derive(Default)]
pub struct Lanes {
    /// The merged stream, reduced to timestamps: it paces the playhead.
    clock: Timeline,
    sessions: BTreeMap<String, SessionEvents>,
    /// Instants of the human prompts on any session's main thread, sorted.
    eras: Vec<DateTime<Utc>>,
    paused: bool,
    /// The last fold made for a session, with the item count it covers.
    folds: BTreeMap<String, (usize, SessionModel)>,
}

impl Lanes {
    /// Load a freshly read run. A playhead parked in the past keeps its
    /// instant. One that was following the edge follows the new edge, and one
    /// paused at the edge stays where it was paused. A read that produced no
    /// events leaves the playhead and its intent as they were.
    pub fn replace(&mut self, data: LaneData) {
        let (was_following, cursor) = (self.clock.follow_head, self.clock.cursor);
        self.clock = Timeline::new();
        self.clock.load_replay(data.merged, 1.0);
        self.clock.replay = false;
        match self.clock.head_ts() {
            None => {
                self.clock.cursor = cursor;
                self.clock.follow_head = was_following;
            }
            Some(_) if was_following => self.clock.cursor = self.clock.head_ts(),
            Some(start) => self.place(cursor.unwrap_or(start)),
        }
        self.eras = data.eras;
        self.sessions = data.events;
        self.folds.clear();
    }

    /// One stage's lane in the order the lanes are drawn: dependency depth
    /// first, then start time. A lane starts when its session's first event is
    /// dated, or when the record or tracker says the stage started. A lane
    /// with neither comes last, in the order the stages were given.
    pub fn lane_order(&self, stages: &[Stage]) -> Vec<usize> {
        let start = |stage: &Stage| {
            stage
                .activity_session()
                .and_then(|id| self.sessions.get(id))
                .and_then(|e| e.items.iter().find_map(|i| i.ts()))
                .or(stage.started_at)
        };
        let mut keyed: Vec<(usize, usize, bool, Option<DateTime<Utc>>)> = stages
            .iter()
            .enumerate()
            .map(|(i, stage)| {
                let start = start(stage);
                (i, stage.depth, start.is_none(), start)
            })
            .collect();
        keyed.sort_by_key(|(_, depth, none, start)| (*depth, *none, *start));
        keyed.into_iter().map(|(i, ..)| i).collect()
    }
    /// Whether the playhead rides the edge.
    pub fn following(&self) -> bool {
        self.clock.following()
    }

    pub fn paused(&self) -> bool {
        self.paused
    }

    /// The edge a run that is still writing events is moving towards: the
    /// wall clock while its newest event is recent, so a tool pending at the
    /// edge is seen to run. A quiet or finished run ends at its newest event,
    /// so an old run never grows an empty tail toward the present.
    fn live_edge(&self) -> Option<DateTime<Utc>> {
        let head = self.clock.head_ts()?;
        Some(if (Utc::now() - head).num_seconds() < LIVE_WINDOW_SECS {
            Utc::now()
        } else {
            head
        })
    }

    /// The right edge of the axis. Parked or paused, it is the newest event or
    /// the playhead, whichever is later: a playhead paused at a live edge sits
    /// at the wall clock, ahead of the newest event.
    pub fn edge(&self) -> Option<DateTime<Utc>> {
        if self.clock.following() {
            return self.live_edge();
        }
        let head = self.clock.head_ts()?;
        Some(self.clock.cursor.map_or(head, |cursor| head.max(cursor)))
    }

    /// The axis: from the oldest event to the edge.
    pub fn span(&self) -> Option<(DateTime<Utc>, DateTime<Utc>)> {
        Some((self.clock.start_ts()?, self.edge()?))
    }

    /// The instant the playhead is drawn at. At the edge that is the edge.
    pub fn drawn_cursor(&self) -> Option<DateTime<Utc>> {
        if self.clock.following() {
            self.edge()
        } else {
            self.clock.cursor
        }
    }

    /// The session's state at the playhead.
    pub fn model(&mut self, session: &str) -> Option<SessionModel> {
        let events = self.sessions.get(session)?;
        // A lane shows no state from after the instant it claims to show.
        // That instant precedes the newest event when a session's clock runs
        // ahead of the viewer's.
        let cursor = match (self.clock.cursor, self.drawn_cursor()) {
            (Some(cursor), Some(drawn)) => Some(cursor.min(drawn)),
            (cursor, _) => cursor,
        };
        let model = Self::folded(events, &mut self.folds, cursor);
        Some(SessionEvents::settled(
            model.clone(),
            self.clock.now_reference(),
        ))
    }

    /// The fold of `events` up to `cursor`. Kept from the last call while the
    /// playhead has not moved past a new item of that session.
    fn folded<'a>(
        events: &SessionEvents,
        folds: &'a mut BTreeMap<String, (usize, SessionModel)>,
        cursor: Option<DateTime<Utc>>,
    ) -> &'a SessionModel {
        let due = events.due(cursor);
        let (folded, model) = folds
            .entry(events.session.clone())
            .or_insert_with(|| (usize::MAX, SessionModel::new(events.session.clone())));
        if *folded != due {
            *folded = due;
            *model = events.fold(due);
        }
        model
    }

    /// Move the playhead to an instant. At or past the live edge it follows
    /// the edge.
    pub fn seek(&mut self, target: DateTime<Utc>) {
        self.place(target);
        if self.clock.follow_head {
            self.paused = false;
        }
    }

    /// Put the playhead at an instant and say whether that follows the edge.
    /// In a run that is still writing, the edge is ahead of the newest event,
    /// so an instant between the two is parked, not following. Pause state is
    /// left alone.
    fn place(&mut self, target: DateTime<Utc>) {
        let edge = self.live_edge();
        self.clock.cursor = Some(target);
        self.clock.follow_head = edge.is_none_or(|edge| target >= edge);
        self.clock.reset_pacing();
    }

    /// Move the playhead one step along the axis. A step is a sixtieth of the
    /// axis, so holding the key sweeps the run.
    pub fn step(&mut self, direction: isize) {
        let Some((start, end)) = self.span() else {
            return;
        };
        let from = self.drawn_cursor().unwrap_or(start);
        let step = (end - start).num_milliseconds() / 60;
        let target = from + chrono::Duration::milliseconds(step * direction as i64);
        if target < start {
            self.seek(start);
        } else if target >= end {
            self.go_live();
        } else {
            self.seek(target);
        }
    }

    /// Step to the previous or next human prompt on any session's main thread.
    /// Past the last prompt the playhead follows the edge; before the first it
    /// rests at the start.
    pub fn seek_prompt(&mut self, forward: bool) {
        let Some(cursor) = self.clock.cursor else {
            return;
        };
        let target = if forward {
            self.eras.iter().find(|t| **t > cursor)
        } else {
            self.eras.iter().rev().find(|t| **t < cursor)
        };
        match target {
            Some(t) => self.seek(*t),
            None if forward => self.go_live(),
            None => {
                if let Some(start) = self.clock.start_ts() {
                    self.seek(start);
                }
            }
        }
    }

    /// Follow the edge again. The playhead goes to the newest event, as
    /// [`replace`](Self::replace) puts it: the lanes are still drawn at the
    /// wall clock, and a newest event dated ahead of that clock is not one the
    /// playhead could pace towards.
    pub fn go_live(&mut self) {
        self.paused = false;
        self.clock.reset_pacing();
        self.clock.cursor = self.clock.head_ts();
        self.clock.follow_head = true;
    }

    /// Freeze when playing, or resume from the playhead when paused or parked.
    pub fn toggle_pause(&mut self) {
        if self.playing() {
            // Freeze at the instant on screen. At a live edge that is the
            // wall clock, ahead of the newest event.
            self.clock.cursor = self.drawn_cursor();
            self.paused = true;
            self.clock.follow_head = false;
        } else {
            self.paused = false;
            self.clock.follow_head = true;
        }
    }

    pub fn playing(&self) -> bool {
        self.clock.follow_head && !self.paused
    }

    /// Pace a playing playhead toward the edge by the real time that passed.
    pub fn advance(&mut self, elapsed: std::time::Duration) {
        self.clock.advance(elapsed, self.paused);
        self.clock.folded = self.clock.fold_target();
    }
}

/// One tool call as a stretch of time. A pending call has no end on record, so
/// it runs to `until`, the instant the lane is drawn at.
pub struct ToolSpan {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub state: ToolState,
}

pub fn tool_spans(agent: &AgentInfo, until: DateTime<Utc>) -> Vec<ToolSpan> {
    agent
        .tool_calls()
        .filter_map(|call| {
            let start = call.ts?;
            let end = match call.state {
                ToolState::Pending => until.max(start),
                ToolState::Ok | ToolState::Err => call.end_ts.unwrap_or(start).max(start),
            };
            Some(ToolSpan {
                start,
                end,
                state: call.state,
            })
        })
        .collect()
}

/// Maps instants to columns of a lane's track. Linear in time, so a silent
/// stretch stays an empty stretch whatever else the run was doing.
pub struct Track {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub width: usize,
}

impl Track {
    pub fn new(start: DateTime<Utc>, end: DateTime<Utc>, width: usize) -> Self {
        Track { start, end, width }
    }

    pub fn column(&self, ts: DateTime<Utc>) -> usize {
        let span = (self.end - self.start).num_milliseconds();
        if span <= 0 || self.width < 2 {
            return 0;
        }
        let offset = (ts.max(self.start) - self.start)
            .num_milliseconds()
            .min(span);
        ((offset as f64 / span as f64) * (self.width - 1) as f64).round() as usize
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fact::{AgentKind, Fact, Outcome};
    use crate::workflow::model::{
        Activity, AssociationState, RecordStage, WorkflowRecord, from_record,
    };

    fn at(text: &str) -> DateTime<Utc> {
        text.parse().unwrap()
    }

    /// One dated record: a single fact about `agent`, at the record's own time.
    fn item(ts: &str, agent: &str, kind: FactKind) -> ReplayItem {
        let ts = at(ts);
        ReplayItem::at(
            Some(ts),
            vec![Fact {
                agent: Some(agent.to_string()),
                ts: Some(ts),
                kind,
            }],
        )
    }

    fn prompt(ts: &str) -> ReplayItem {
        item(ts, MAIN_ID, FactKind::Prompt("do it".into()))
    }

    fn tool(ts: &str, agent: &str, call: &str) -> ReplayItem {
        item(
            ts,
            agent,
            FactKind::ToolStart {
                call: call.into(),
                name: "Bash".into(),
                summary: None,
            },
        )
    }

    fn tool_end(ts: &str, agent: &str, call: &str, outcome: Outcome) -> ReplayItem {
        item(
            ts,
            agent,
            FactKind::ToolEnd {
                call: call.into(),
                outcome,
            },
        )
    }

    fn birth(ts: &str, agent: &str) -> ReplayItem {
        item(
            ts,
            agent,
            FactKind::Agent {
                kind: AgentKind::Subagent,
                parent: Some(MAIN_ID.to_string()),
                agent_type: None,
                description: Some("review".into()),
                spawned_by: None,
                interactive: false,
            },
        )
    }

    /// A session with one finished tool, a subagent that is born at 10:00:06
    /// and fails a tool, and a tool that is still pending at the edge.
    fn session_a() -> SessionEvents {
        SessionEvents::new(
            "a".into(),
            "claude".into(),
            vec![
                prompt("2026-12-05T10:00:00Z"),
                tool("2026-12-05T10:00:01Z", MAIN_ID, "m1"),
                tool_end("2026-12-05T10:00:05Z", MAIN_ID, "m1", Outcome::Ok),
                birth("2026-12-05T10:00:06Z", "sub"),
                tool("2026-12-05T10:00:07Z", "sub", "s1"),
                tool_end("2026-12-05T10:00:20Z", "sub", "s1", Outcome::Err),
                tool("2026-12-05T10:00:30Z", MAIN_ID, "m2"),
            ],
        )
    }

    /// A session that starts earlier, overlaps the first, and has nothing
    /// pending at its edge.
    fn session_b() -> SessionEvents {
        SessionEvents::new(
            "b".into(),
            "claude".into(),
            vec![
                prompt("2026-12-05T09:59:00Z"),
                tool("2026-12-05T09:59:10Z", MAIN_ID, "b1"),
                tool_end("2026-12-05T10:00:10Z", MAIN_ID, "b1", Outcome::Ok),
                prompt("2026-12-05T10:00:40Z"),
            ],
        )
    }

    fn data(events: Vec<SessionEvents>) -> LaneData {
        LaneData::new(events.into_iter().map(|e| (e.session.clone(), e)).collect())
    }

    fn lanes(events: Vec<SessionEvents>) -> Lanes {
        let mut lanes = Lanes::default();
        lanes.replace(data(events));
        lanes
    }

    fn main_tool(model: &SessionModel) -> ToolState {
        model
            .agent(MAIN_ID)
            .unwrap()
            .tool_calls()
            .next()
            .unwrap()
            .state
    }

    fn sub_tool(model: &SessionModel) -> ToolState {
        model
            .agent("sub")
            .unwrap()
            .tool_calls()
            .next()
            .unwrap()
            .state
    }

    #[test]
    fn the_axis_spans_the_union_of_every_session() {
        let lanes = lanes(vec![session_b()]);
        assert_eq!(
            lanes.span(),
            Some((at("2026-12-05T09:59:00Z"), at("2026-12-05T10:00:40Z")))
        );
        // One session's events alone do not reach the other's start.
        let mut both = super::tests::lanes(vec![session_b(), session_a()]);
        both.seek(at("2026-12-05T10:00:39Z"));
        assert_eq!(
            both.span(),
            Some((at("2026-12-05T09:59:00Z"), at("2026-12-05T10:00:40Z")))
        );
    }

    #[test]
    fn a_quiet_run_ends_at_its_newest_event() {
        // The newest event is long past, pending tool or not, so the axis ends
        // there instead of growing an empty tail toward the present.
        let mut quiet = lanes(vec![session_a()]);
        assert_eq!(quiet.edge(), Some(at("2026-12-05T10:00:30Z")));
        assert_eq!(quiet.drawn_cursor(), Some(at("2026-12-05T10:00:30Z")));

        // Parked in the past, the axis ends at the newest event either way.
        quiet.seek(at("2026-12-05T10:00:03Z"));
        assert_eq!(quiet.edge(), Some(at("2026-12-05T10:00:30Z")));
        assert_eq!(quiet.drawn_cursor(), Some(at("2026-12-05T10:00:03Z")));
    }

    #[test]
    fn a_run_still_writing_events_is_live_at_its_edge() {
        let now: DateTime<Utc> = Utc::now();
        let recent = SessionEvents::new(
            "now".into(),
            "claude".into(),
            vec![prompt(&now.to_rfc3339())],
        );
        let mut live = lanes(vec![recent]);
        assert!(
            live.edge().unwrap() >= now,
            "a fresh edge runs to the wall clock"
        );
        assert!(live.drawn_cursor().unwrap() >= now);
        live.go_live();
        assert!(live.following());
    }

    #[test]
    fn seeking_backwards_restores_each_session_as_it_stood() {
        let mut lanes = lanes(vec![session_a(), session_b()]);
        let a = lanes.model("a").unwrap();
        assert_eq!(a.agent_count(), 2, "both agents exist at the edge");
        assert_eq!(a.tool_count(), 3);
        assert_eq!(sub_tool(&a), ToolState::Err);

        // The instant before the subagent's tool ends: it is still running.
        lanes.seek(at("2026-12-05T10:00:10Z"));
        let a = lanes.model("a").unwrap();
        assert_eq!(a.tool_count(), 2);
        assert_eq!(sub_tool(&a), ToolState::Pending);
        assert!(
            !lanes.following(),
            "a seek into the past parks the playhead"
        );

        // Before the subagent was born it does not exist, and its tool with it.
        lanes.seek(at("2026-12-05T10:00:03Z"));
        let a = lanes.model("a").unwrap();
        assert_eq!(a.agent_count(), 1, "the subagent un-finishes");
        assert_eq!(a.tool_count(), 1);
        assert_eq!(main_tool(&a), ToolState::Pending);

        // The other session reads at the same instant.
        let b = lanes.model("b").unwrap();
        assert_eq!(b.tool_count(), 1);
        assert_eq!(
            main_tool(&b),
            ToolState::Pending,
            "its tool ends at 10:00:10"
        );

        // Back at the edge everything is as it was.
        lanes.go_live();
        assert_eq!(lanes.clock.cursor, Some(at("2026-12-05T10:00:40Z")));
        let a = lanes.model("a").unwrap();
        assert_eq!(a.tool_count(), 3);
        assert_eq!(sub_tool(&a), ToolState::Err);
        assert_eq!(main_tool(&a), ToolState::Ok);
    }

    #[test]
    fn a_seek_equals_the_fold_of_the_events_dated_up_to_it() {
        let session = session_a();
        let mut lanes = lanes(vec![session_a(), session_b()]);
        for text in [
            "2026-12-05T09:58:00Z",
            "2026-12-05T10:00:00Z",
            "2026-12-05T10:00:02Z",
            "2026-12-05T10:00:05Z",
            "2026-12-05T10:00:05.500Z",
            "2026-12-05T10:00:06Z",
            "2026-12-05T10:00:21Z",
            "2026-12-05T10:00:40Z",
        ] {
            // Arrived at from the edge ...
            lanes.go_live();
            lanes.seek(at(text));
            let now = lanes.clock.now_reference();
            let backwards = lanes.model("a").unwrap();
            // ... and from the start.
            lanes.seek(at("2026-12-05T09:58:00Z"));
            lanes.seek(at(text));
            let forwards = lanes.model("a").unwrap();
            // The fold of exactly the events dated up to the instant.
            let mut straight = SessionModel::new("a".into());
            for item in &session.items {
                if item.ts().is_some_and(|t| t <= at(text)) {
                    for fact in &item.facts {
                        straight.apply_fact(fact);
                    }
                }
            }
            let straight = SessionEvents::settled(straight, now);
            assert!(backwards == straight, "from the edge at {text}");
            assert!(forwards == straight, "from the start at {text}");
        }
    }

    #[test]
    fn a_parked_playhead_keeps_its_instant_across_a_refresh() {
        let mut lanes = lanes(vec![session_a()]);
        lanes.seek(at("2026-12-05T10:00:03Z"));
        // The session grew while the playhead was parked.
        let mut grown = session_a();
        grown.items.push(prompt("2026-12-05T10:05:00Z"));
        lanes.replace(data(vec![grown]));
        assert_eq!(lanes.clock.cursor, Some(at("2026-12-05T10:00:03Z")));
        assert!(!lanes.following());
        assert_eq!(lanes.model("a").unwrap().tool_count(), 1);

        // Following the edge rides it to the new events.
        lanes.go_live();
        lanes.replace(data(vec![session_b()]));
        assert_eq!(lanes.clock.cursor, Some(at("2026-12-05T10:00:40Z")));
        assert!(lanes.following());
    }

    #[test]
    fn pausing_at_the_edge_holds_the_playhead_while_the_run_grows() {
        let mut lanes = lanes(vec![session_a()]);
        lanes.toggle_pause();
        assert!(lanes.paused());
        let mut grown = session_a();
        grown
            .items
            .push(tool_end("2026-12-05T10:00:50Z", MAIN_ID, "m2", Outcome::Ok));
        grown.items.push(prompt("2026-12-05T10:05:00Z"));
        lanes.replace(data(vec![grown]));
        assert_eq!(lanes.clock.cursor, Some(at("2026-12-05T10:00:30Z")));
        assert!(
            lanes.paused(),
            "a refresh does not resume a paused playhead"
        );
        let last = lanes
            .model("a")
            .unwrap()
            .agent(MAIN_ID)
            .unwrap()
            .tool_calls()
            .last()
            .unwrap()
            .state;
        assert_eq!(last, ToolState::Pending);
        lanes.toggle_pause();
        assert!(lanes.playing());
    }

    #[test]
    fn a_step_moves_along_the_axis_and_reaches_both_ends() {
        let mut lanes = lanes(vec![session_b()]);
        lanes.seek(at("2026-12-05T10:00:20Z"));
        lanes.step(1);
        let after = lanes.clock.cursor.unwrap();
        assert!(after > at("2026-12-05T10:00:20Z") && after < at("2026-12-05T10:00:40Z"));
        for _ in 0..120 {
            lanes.step(-1);
        }
        assert_eq!(lanes.clock.cursor, Some(at("2026-12-05T09:59:00Z")));
        for _ in 0..120 {
            lanes.step(1);
        }
        assert!(
            lanes.following(),
            "stepping past the newest event follows the edge"
        );
    }

    #[test]
    fn era_steps_cross_sessions() {
        let mut lanes = lanes(vec![session_a(), session_b()]);
        lanes.seek(at("2026-12-05T09:58:00Z"));
        lanes.seek_prompt(true);
        assert_eq!(lanes.clock.cursor, Some(at("2026-12-05T09:59:00Z")));
        lanes.seek_prompt(true);
        assert_eq!(lanes.clock.cursor, Some(at("2026-12-05T10:00:00Z")));
        lanes.seek_prompt(false);
        assert_eq!(lanes.clock.cursor, Some(at("2026-12-05T09:59:00Z")));
        lanes.seek_prompt(false);
        assert_eq!(
            lanes.clock.cursor,
            Some(at("2026-12-05T09:59:00Z")),
            "clamped to the start"
        );
        lanes.go_live();
        lanes.seek_prompt(true);
        assert!(
            lanes.following(),
            "past the last prompt the playhead follows the edge"
        );
    }

    #[test]
    fn a_pending_tool_runs_to_the_instant_the_lane_is_drawn_at() {
        let lanes = lanes(vec![session_a()]);
        let main = lanes.sessions["a"]
            .whole_at(None)
            .agent(MAIN_ID)
            .unwrap()
            .clone();
        let spans = tool_spans(&main, at("2026-12-05T10:01:00Z"));
        assert_eq!(spans.len(), 2);
        assert_eq!(
            (spans[0].state, spans[0].end),
            (ToolState::Ok, at("2026-12-05T10:00:05Z"))
        );
        assert_eq!(
            (spans[1].state, spans[1].start, spans[1].end),
            (
                ToolState::Pending,
                at("2026-12-05T10:00:30Z"),
                at("2026-12-05T10:01:00Z")
            )
        );
        // Drawn before the pending tool started, it is not on the lane yet.
        let before = tool_spans(&main, at("2026-12-05T10:00:10Z"));
        assert_eq!(before.len(), 2);
        assert_eq!(before[1].end, before[1].start);
    }

    #[test]
    fn track_columns_are_linear_in_time_and_clamped() {
        let track = Track::new(at("2026-12-05T10:00:00Z"), at("2026-12-05T10:01:00Z"), 61);
        assert_eq!(track.column(at("2026-12-05T10:00:00Z")), 0);
        assert_eq!(track.column(at("2026-12-05T10:00:30Z")), 30);
        assert_eq!(track.column(at("2026-12-05T10:01:00Z")), 60);
        assert_eq!(track.column(at("2026-12-05T09:00:00Z")), 0);
    }

    #[test]
    fn lanes_are_ordered_by_depth_then_start_time() {
        let stage = |id: &str, start: Option<&str>| RecordStage {
            id: id.into(),
            name: Some(id.into()),
            started_at: start.map(str::to_string),
            ..Default::default()
        };
        let mut child = stage("child", None);
        child.depends_on = vec!["late".into()];
        child.session = Some("b".into());
        let mut blank = stage("blank", None);
        blank.depends_on = vec!["late".into()];
        let record = WorkflowRecord {
            stages: vec![
                stage("late", Some("2026-12-05T09:00:00Z")),
                stage("early", Some("2026-12-05T10:00:00Z")),
                child,
                blank,
            ],
            ..Default::default()
        };
        let activities = BTreeMap::from([(
            "b".into(),
            Activity {
                provider: Some("claude".into()),
                ..Default::default()
            },
        )]);
        let out = from_record(&record, &[], &activities, Vec::new(), Vec::new());
        // `child` starts when its session does (09:59). `blank` has no start,
        // so it comes last.
        let names: Vec<&str> = lanes(vec![session_b()])
            .lane_order(&out.stages)
            .iter()
            .map(|&i| out.stages[i].id.as_str())
            .collect();
        assert_eq!(names, ["late", "early", "child", "blank"]);
    }

    #[test]
    fn a_stage_borrows_a_lane_only_when_the_list_shows_its_activity() {
        let record = WorkflowRecord {
            stages: vec![RecordStage {
                id: "linked".into(),
                session: Some("a".into()),
                ..Default::default()
            }],
            ..Default::default()
        };
        let activity = Activity {
            provider: Some("claude".into()),
            ..Default::default()
        };
        let readable = BTreeMap::from([("a".into(), activity)]);
        let out = from_record(&record, &[], &readable, Vec::new(), Vec::new());
        assert_eq!(out.stages[0].activity_session(), Some("a"));

        // The same stage when its session cannot be read: stale, no activity,
        // and so no lane rows borrowed from anywhere else.
        let out = from_record(&record, &[], &BTreeMap::new(), Vec::new(), Vec::new());
        assert_eq!(out.stages[0].association.state, AssociationState::Stale);
        assert_eq!(out.stages[0].activity_session(), None);

        // Two stages naming one session: a conflict for both.
        let mut record = record;
        record.stages.push(RecordStage {
            id: "twin".into(),
            session: Some("a".into()),
            ..Default::default()
        });
        let out = from_record(&record, &[], &readable, Vec::new(), Vec::new());
        for stage in &out.stages {
            assert_eq!(stage.association.state, AssociationState::Conflict);
            assert_eq!(stage.activity_session(), None);
        }
    }

    /// A session long enough that a seek below its end resumes from a rung.
    fn long_session() -> SessionEvents {
        let start = at("2026-12-05T10:00:00Z");
        let items: Vec<ReplayItem> = (0..STRIDE + 5)
            .map(|i| {
                let ts = start + chrono::Duration::milliseconds(2 * i as i64);
                ReplayItem::at(
                    Some(ts),
                    vec![Fact {
                        agent: Some(MAIN_ID.to_string()),
                        ts: Some(ts),
                        // Ten tokens each. A re-applied item would count twice.
                        kind: FactKind::Tokens {
                            output: 10,
                            dedup: None,
                        },
                    }],
                )
            })
            .collect();
        SessionEvents::new("long".into(), "claude".into(), items)
    }

    #[test]
    fn a_fold_past_the_first_rung_resumes_after_that_rung() {
        let events = long_session();
        // Each item states ten tokens, so the token count is ten per item.
        let tokens = |model: &SessionModel| model.agent(MAIN_ID).unwrap().output_tokens;
        assert_eq!(tokens(&events.fold(STRIDE)), 10 * STRIDE as u64);
        assert_eq!(tokens(&events.fold(STRIDE + 1)), 10 * (STRIDE as u64 + 1));
        assert_eq!(tokens(&events.whole_at(None)), 10 * (STRIDE as u64 + 5));
    }

    #[test]
    fn a_seek_into_a_long_session_shows_its_own_events_once() {
        let mut lanes = lanes(vec![long_session()]);
        let seek_to = |lanes: &mut Lanes, items: usize| {
            // One millisecond before item `items`, so exactly `items` are due.
            let ts =
                at("2026-12-05T10:00:00Z") + chrono::Duration::milliseconds(2 * items as i64 - 1);
            lanes.seek(ts);
            lanes
                .model("long")
                .unwrap()
                .agent(MAIN_ID)
                .unwrap()
                .output_tokens
                / 10
        };
        assert_eq!(seek_to(&mut lanes, STRIDE), STRIDE as u64);
        assert_eq!(seek_to(&mut lanes, STRIDE + 2), (STRIDE + 2) as u64);
    }

    #[test]
    fn track_columns_clamp_an_instant_past_the_end() {
        let track = Track::new(at("2026-12-05T10:00:00Z"), at("2026-12-05T10:01:00Z"), 61);
        assert_eq!(track.column(at("2026-12-05T11:00:00Z")), 60);
        assert_eq!(track.column(at("2026-12-05T10:01:00Z")), 60);
    }

    /// A session whose newest event is a minute old: recent enough that the
    /// run counts as live and its edge is the wall clock.
    fn live_session() -> SessionEvents {
        let head = Utc::now() - chrono::Duration::seconds(60);
        SessionEvents::new(
            "live".into(),
            "claude".into(),
            vec![ReplayItem::at(
                Some(head),
                vec![Fact {
                    agent: Some(MAIN_ID.to_string()),
                    ts: Some(head),
                    kind: FactKind::ToolStart {
                        call: "p".into(),
                        name: "Bash".into(),
                        summary: None,
                    },
                }],
            )],
        )
    }

    #[test]
    fn pausing_or_stepping_back_from_a_live_edge_starts_where_it_is_drawn() {
        let head = Utc::now() - chrono::Duration::seconds(60);
        let mut lanes = super::tests::lanes(vec![live_session()]);
        let drawn = lanes.drawn_cursor().unwrap();
        assert!(
            drawn - head >= chrono::Duration::seconds(59),
            "a live edge is drawn at the wall clock"
        );

        // Pausing freezes the instant on screen, not the newest event.
        lanes.toggle_pause();
        assert!(lanes.paused());
        let frozen = lanes.drawn_cursor().unwrap();
        assert!(
            frozen - head >= chrono::Duration::seconds(59),
            "paused at {frozen}, newest event at {head}"
        );
        assert!(
            lanes.edge().unwrap() >= frozen,
            "the axis still reaches the paused instant"
        );

        // One step back moves one step back from the instant on screen.
        let mut lanes = super::tests::lanes(vec![live_session()]);
        let newest = lanes.clock.head_ts().unwrap();
        lanes.step(-1);
        let stepped = lanes.drawn_cursor().unwrap();
        assert!(
            stepped > newest,
            "one step back landed at {stepped}, before the newest event at {newest}"
        );
        assert!(!lanes.following());
    }

    #[test]
    fn a_refresh_that_reads_nothing_keeps_a_parked_playhead() {
        let mut lanes = lanes(vec![session_a()]);
        lanes.seek(at("2026-12-05T10:00:03Z"));
        lanes.replace(LaneData::default());
        assert_eq!(lanes.clock.cursor, Some(at("2026-12-05T10:00:03Z")));
        assert!(
            !lanes.following(),
            "an empty read leaves the playhead parked"
        );

        // The next good read must not carry it to the new edge.
        let mut grown = session_a();
        grown.items.push(prompt("2026-12-05T10:05:00Z"));
        lanes.replace(data(vec![grown]));
        assert_eq!(lanes.clock.cursor, Some(at("2026-12-05T10:00:03Z")));
        assert!(!lanes.following());
    }

    /// A session whose clock runs ahead of the viewer's: one tool an hour
    /// ago, then one a minute from now and one tomorrow.
    fn skewed_session() -> SessionEvents {
        let now = Utc::now();
        let tool_at = |offset: i64| {
            let ts = now + chrono::Duration::seconds(offset);
            ReplayItem::at(
                Some(ts),
                vec![Fact {
                    agent: Some(MAIN_ID.to_string()),
                    ts: Some(ts),
                    kind: FactKind::ToolStart {
                        call: offset.to_string(),
                        name: "Bash".into(),
                        summary: None,
                    },
                }],
            )
        };
        SessionEvents::new(
            "skewed".into(),
            "claude".into(),
            vec![tool_at(-3600), tool_at(60), tool_at(86_400)],
        )
    }

    #[test]
    fn going_live_with_a_future_dated_event_keeps_following() {
        let mut lanes = super::tests::lanes(vec![skewed_session()]);
        lanes.go_live();
        assert!(
            lanes.following(),
            "the playhead sits at {} and the newest event at {}",
            lanes.clock.cursor.unwrap(),
            lanes.clock.head_ts().unwrap()
        );
        assert!(lanes.drawn_cursor().unwrap() <= Utc::now());
    }

    #[test]
    fn advancing_at_a_live_edge_never_reaches_a_future_dated_event() {
        let mut lanes = super::tests::lanes(vec![skewed_session()]);
        lanes.go_live();
        lanes.advance(std::time::Duration::from_secs(10));
        assert_eq!(
            lanes.model("skewed").unwrap().tool_count(),
            1,
            "only the tool that is not dated ahead of the viewer's clock"
        );
        assert!(lanes.following());
    }
}
