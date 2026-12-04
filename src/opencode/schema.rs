//! Serde models for the JSON payloads opencode stores in its SQLite DB.
//!
//! These types hold the fields needed by the graph after decoding V2 messages
//! and parts. Unknown fields are ignored.

use serde::Deserialize;

/// A `message` row's `data` blob. `role` selects user vs assistant; the rest is
/// per-role metadata the graph surfaces (model, tokens, completion).
#[derive(Debug, Clone, Deserialize, Default)]
pub struct MessageData {
    #[serde(default)]
    pub role: Option<String>,
    /// Sub-session agent name (`explore`, `general`, `plan`, …). On the child
    /// session's own messages; also on the root.
    #[serde(default)]
    pub agent: Option<String>,
    /// Assistant-only: the model id (e.g. `claude-opus-4-8`).
    #[serde(rename = "modelID", default)]
    pub model_id: Option<String>,
    /// Assistant-only: `null`/absent while the turn is still in flight - the
    /// in-flight ground-truth signal, analogous to a pending tool call.
    #[serde(default)]
    pub finish: Option<String>,
    /// Assistant-only token usage.
    #[serde(default)]
    pub tokens: Option<Tokens>,
    #[serde(default)]
    pub time: Option<TimeCreatedCompleted>,
}

/// Assistant token usage. Only `output` reaches a card, but the shape is kept
/// whole for future use; all fields default to 0.
#[derive(Debug, Clone, Deserialize, Default)]
pub struct Tokens {
    #[serde(default)]
    pub input: u64,
    #[serde(default)]
    pub output: u64,
    #[serde(default)]
    pub reasoning: u64,
}

/// A message's `time` object (epoch millis).
#[derive(Debug, Clone, Deserialize, Default)]
pub struct TimeCreatedCompleted {
    #[serde(default)]
    pub created: Option<i64>,
    #[serde(default)]
    pub completed: Option<i64>,
}

/// A `part` row's `data` blob. `type` selects the variant; the graph cares about
/// `tool` (tool calls, incl. `task` spawns), `text`/`reasoning` (assistant
/// text), and `subtask` (slash-command sub-agents).
#[derive(Debug, Clone, Deserialize, Default)]
pub struct PartData {
    #[serde(rename = "type", default)]
    pub kind: Option<String>,

    // --- tool parts ---
    /// The tool name (`bash`, `read`, `task`, …). `task` is the spawn edge.
    #[serde(default)]
    pub tool: Option<String>,
    /// The provider tool-call id - the spawn/completion join key for `task`.
    #[serde(rename = "callID", default)]
    pub call_id: Option<String>,
    #[serde(default)]
    pub state: Option<ToolState>,

    // --- text / reasoning parts ---
    #[serde(default)]
    pub text: Option<String>,

    // --- subtask parts (slash-command sub-agents) ---
    #[serde(default)]
    pub prompt: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub agent: Option<String>,
}

/// The `state` object on a tool part: status + optional timing + `task` linkage.
#[derive(Debug, Clone, Deserialize, Default)]
pub struct ToolState {
    /// `pending` (in flight), `completed`, or `error`. Absent → treated pending.
    #[serde(default)]
    pub status: Option<String>,
    /// Tool input; for `task` this is `{description, prompt, subagent_type}`.
    #[serde(default)]
    pub input: serde_json::Value,
    #[serde(default)]
    pub time: Option<ToolTime>,
    #[serde(default)]
    pub metadata: Option<ToolMetadata>,
}

/// A tool call's `state.time` span (epoch millis).
#[derive(Debug, Clone, Deserialize, Default)]
pub struct ToolTime {
    #[serde(default)]
    pub start: Option<i64>,
    #[serde(default)]
    pub end: Option<i64>,
}

/// A tool call's `state.metadata`. For a `task` part, `sessionId` names the
/// spawned child session - the second, independent spawn join (the first being
/// `session.parent_id`).
#[derive(Debug, Clone, Deserialize, Default)]
pub struct ToolMetadata {
    #[serde(rename = "sessionID", alias = "sessionId", default)]
    pub session_id: Option<String>,
}

/// The typed `task`-input view (mirrors Claude's `AgentToolInput`).
#[derive(Debug, Clone, Deserialize, Default)]
pub struct TaskInput {
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default, alias = "agent")]
    pub subagent_type: Option<String>,
}

impl PartData {
    /// The typed `task` input, if this is a `task` tool part.
    pub fn task_input(&self) -> Option<TaskInput> {
        let state = self.state.as_ref()?;
        serde_json::from_value(state.input.clone()).ok()
    }

    /// Decode a V2 content part, whose tool envelope and timing sit outside
    /// the tool state.
    pub fn from_v2(value: &serde_json::Value) -> Self {
        let mut part: Self = serde_json::from_value(value.clone()).unwrap_or_default();
        if part.kind.as_deref() == Some("tool") {
            part.tool = value
                .get("name")
                .and_then(|v| v.as_str())
                .map(str::to_owned);
            part.call_id = value.get("id").and_then(|v| v.as_str()).map(str::to_owned);
            if let Some(state) = &mut part.state {
                if part.tool.as_deref() == Some("subagent")
                    && value["state"]["metadata"]["status"].as_str() == Some("running")
                {
                    state.status = Some("running".into());
                }
                let time = &value["time"];
                state.time = Some(ToolTime {
                    start: time["ran"].as_i64().or_else(|| time["created"].as_i64()),
                    end: time["completed"].as_i64(),
                });
            }
        }
        part
    }
}

#[cfg(test)]
mod tests {
    use super::PartData;

    #[test]
    fn background_subagent_acknowledgement_is_not_completion() {
        let part = PartData::from_v2(&serde_json::json!({
            "type": "tool",
            "name": "subagent",
            "id": "call",
            "state": {
                "status": "completed",
                "metadata": { "status": "running", "sessionID": "ses_child" },
                "input": { "agent": "reviewer" }
            },
            "time": { "created": 10, "ran": 11, "completed": 12 }
        }));
        let state = part.state.as_ref().unwrap();
        assert_eq!(state.status.as_deref(), Some("running"));
        assert_eq!(
            state.metadata.as_ref().unwrap().session_id.as_deref(),
            Some("ses_child")
        );
        assert_eq!(
            part.task_input().unwrap().subagent_type.as_deref(),
            Some("reviewer")
        );
        assert_eq!(state.time.as_ref().unwrap().start, Some(11));
    }
}
