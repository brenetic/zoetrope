//! One session's events for the workflow view, dated and ordered exactly as
//! the session graph orders them, with a fold ladder so any prefix of the

use chrono::{DateTime, Utc};

use crate::state::session::SessionModel;
use crate::tailer::ReplayItem;

/// One session's events, dated and ordered as the session graph orders them.
#[derive(Clone)]
pub struct SessionEvents {
    pub session: String,
    pub provider: String,
    pub items: Vec<ReplayItem>,
    /// The fold of every item, before liveness is derived.
    whole: SessionModel,
}

impl std::fmt::Debug for SessionEvents {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionEvents")
            .field("session", &self.session)
            .field("provider", &self.provider)
            .field("items", &self.items.len())
            .finish()
    }
}

impl SessionEvents {
    /// Fold every item once, off the UI thread, so the list layout reads its
    /// summary from the fold instead of reading the transcript again.
    pub fn new(session: String, provider: String, items: Vec<ReplayItem>) -> Self {
        let mut model = SessionModel::new(session.clone());
        for item in &items {
            for fact in &item.facts {
                model.apply_fact(fact);
            }
        }
        SessionEvents {
            session,
            provider,
            items,
            whole: model,
        }
    }

    /// The model with liveness judged against `now`, as the session graph
    /// derives it after a fold.
    fn settled(mut model: SessionModel, now: Option<DateTime<Utc>>) -> SessionModel {
        model.recompute_group_status();
        model.recompute_liveness(now);
        model
    }

    /// The session as it stands with every event folded. `now` is the clock
    /// liveness is judged against.
    pub fn whole_at(&self, now: Option<DateTime<Utc>>) -> SessionModel {
        Self::settled(self.whole.clone(), now)
    }
}
