//! Workflow overview: one read-only view over several agents and stages.
//!
//! Sources are intentionally separate:
//! - Beads or a workflow record states stages, dependencies and outcomes.
//! - Herdr states terminal identity and observed activity.
//! - Zoetrope's session readers state what the associated session is doing.
//!
//! The view never infers that two sessions are one workflow because their panes
//! are adjacent or their working directories match.

mod lanes;
mod model;
mod source;
mod view;
pub use model::{
    Activity, AgentActivity, AgentGroup, AssociationState, BeadDep, BeadIssue, Deadline, Overview,
    OverviewMode, RecordStage, RunScope, SourceNote, SourceState, Stage, StageSource, TerminalObs,
    TerminalSource, WorkflowRecord,
};
pub use source::{LoadOptions, load as load_overview, load_activity, parse_bd_export};
pub use view::run;
