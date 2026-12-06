# Workflow overview

`zoe workflow` is a read-only, higher-level view of one piece of work across
several agents and processes. It lists stages, their dependencies, the agent or
process assigned to each, and what that agent is doing now. Selecting a stage
shows the detail in place. The individual session graph is still one key away.

It does not replace the session view. `zoe`, `zoe <id>`, replay, follow and the
scrubber behave exactly as before.

## Launching it

```bash
zoe workflow                         # no workflow: agents grouped by Herdr place
zoe workflow <bead-id>               # Beads run rooted at that bead
zoe workflow <bead-id> --tracker /shared/beads --worktree /work/tree
zoe workflow --record run.json       # a coordinator's JSON record
```

In Herdr desktop, open it in a tab:

```bash
herdr-app do tab.new --name workflow --folder "$PWD" \
  --argv '["zoe","workflow"]'
```

Add the bead id or flags to the array for a Beads run. In the Herdr terminal
client, run the same command in a pane beside the agents.

Keys: `j`/`k` move, `t` show or hide each stage's agent rows, `f` focus the
explicitly associated Herdr terminal, `g` open the selected session graph, `r`
read all sources again, `?` help, `q` quit.
The view refreshes every five seconds, or as `--refresh` says.

## Lanes layout

`tab` switches between the list and a lanes layout. The list is unchanged;
`tab` switches back.

The lanes layout puts every stage of the run on one shared time axis. Each
stage is a lane, ordered by dependency depth and then by start time. Inside a
lane, the stage's session is drawn as one row for its main agent and one row
for each subagent that exists at the playhead, with every tool call as a
stretch of the lane. A call that ended well is green, a failed one is red, and
one still running is gold with its head at the playhead. Where an agent ran
nothing, the lane is empty. A stage with no session, such as a process, keeps
its recorded outcome in the lane header and shows no activity.

The axis is built from the events of every session the run names, merged by
each event's own timestamp. A session that is still writing events keeps the
axis moving: its newest events appear at the live edge.

| Key | In the lanes layout |
| --- | --- |
| `h`, `l`, left, right | scrub back and forward along the axis |
| `home` | go to the start of the run |
| `end`, `L` | return to the live edge |
| `space` | pause, or resume from the playhead |
| `[`, `]` | step to the previous or next prompt on any session |
| `j`, `k` | move between lanes |
| `tab` | back to the list layout |

The header line above the lanes says which instant the lanes show: `live` at
the edge, `as of` a time when scrubbed back, or `paused` at the edge. Seeking
backwards shows the run as it stood at that instant. An agent that had not
started yet has no row, a tool that had not finished is still running, and the
agent and tool counts in each lane header fall to what was true then.

A stage borrows activity only through the association the list layout uses. A
missing or conflicting stage is labelled that way in its lane header and shows
no activity. A stale stage is labelled `stale`; it shows its own session's
activity when that session can still be read, and nothing when it cannot.

## Where the data comes from

The three sources keep their own responsibilities.

| Source | Supplies | Never supplies |
| --- | --- | --- |
| Beads, or a workflow record | stages, dependencies, recorded outcome, findings | live terminal activity |
| Herdr Core, Herdr app, Herdr panes | terminal identity, place, agent label, live status | proof that a stage passed |
| Zoetrope session readers | session status, latest prompt, latest tool, each agent of the session's tree, session events for the lanes | workflow membership |

A running terminal is live activity, not an outcome. A stage passes because the
workflow record or Beads says so. The detail pane shows `outcome`, `activity`,
and `association` as separate fields.

Each stage row also shows what the run records about the stage itself:

- The deadline, as the time left (`due in 2h 4m`). A deadline that has passed
  reads `overdue 5m` and is marked in red. A deadline that is missing or is
  not an RFC 3339 time is not shown.
- The number of findings and the number of blockers, each only when there is
  at least one. The detail pane lists them.
- What the stage is waiting on, from its own blocking dependencies that are
  not closed. A closed, done or passed stage is shown waiting on nothing.
  Waiting is not counted as a blocker, and the detail pane names each
  dependency with its status.

Under each stage the list shows the session's agent tree: the root agent, every
subagent and every workflow group, each indented under its parent with its
status, last tool, tool count and how long it has been silent. A stage shows at
most six agent rows and counts the rest; the detail pane lists the whole tree
with each agent's model and output tokens.

## Beads

Beads is optional. With a repository-local workspace, pass the run's root bead:

```bash
zoe workflow bd-123
```

The tracker defaults to the worktree, or the current directory. When the tracker
and the target worktree are different, name both:

```bash
zoe workflow bd-123 --tracker ~/shared/beads --worktree ~/dev/project
```

The run is scoped to the root bead: its parent-child descendants, plus the
blocking edges connected to them. A shared upstream blocker does not pull in
its other dependents, so two runs in one database do not mix. `bd export` is
read with `--readonly` on each refresh; the viewer never writes a bead, changes
a status, or comments.

Associations use the same explicit keys Beady-eye already documents:

```bash
bd update bd-123 --set-metadata agent_session="$SESSION_ID" \
                 --set-metadata agent_pane="$HERDR_PANE_ID" \
                 --set-metadata agent_provider=opencode \
                 --set-metadata agent_model=gpt-5
```

`agent_pane` is an `hc` address such as `t7` or `vps/t7`, or a Herdr pane id such
as `w1:p1`. The viewer also reads `herdr_terminal`, `herdr_pane`, `agent`,
`agent_name`, `agent_provider`, `provider`, `agent_model`, `model`, `task`,
`findings`, `review_findings`, `blockers`, `blocked`, `deadline`.
`agent_session` is the strongest join because it follows a resumed session to
another pane. The pane id is the fallback. A terminal label is used too:
`agent_session`, or any label ending in `.session`, as `hc get` reports it.

A stage maps to a process rather than an agent by setting `process` and no
session. CodeRabbit is the example: its recorded status and findings are shown,
but it is never treated as a Zoetrope session.

## Workflow record

An orchestrator that does not use Beads can publish the same stages in JSON. The
file is read once per refresh and is never written.

```json
{
  "version": 1,
  "run": "delivery-2026-12-05",
  "title": "Resumable upload",
  "worktree": "/Users/me/dev/project",
  "tracker": "/Users/me/shared/beads",
  "stages": [
    {
      "id": "implement",
      "name": "Implement",
      "status": "closed",
      "depends_on": [],
      "agent": "opencode",
      "provider": "opencode",
      "model": "gpt-5",
      "session": "ses_abc",
      "terminal": "t7",
      "pane": "w1:p1",
      "task": "Add resumable upload",
      "findings": [],
      "blockers": [],
      "started_at": "2026-12-05T09:00:00Z",
      "ended_at": "2026-12-05T10:10:00Z"
    },
    {
      "id": "correctness",
      "name": "Correctness review",
      "status": "open",
      "depends_on": ["implement"],
      "agent": "codex",
      "provider": "codex",
      "session": "019abc",
      "terminal": "t9",
      "findings": ["One unchecked error path"],
      "blockers": []
    },
    {
      "id": "coderabbit",
      "name": "CodeRabbit review",
      "status": "done",
      "depends_on": ["implement"],
      "process": "coderabbit",
      "findings": ["Two nits, no blocking issues"]
    }
  ]
}
```

`dependencies` is accepted as an alias for `depends_on`. `findings` and
`blockers` accept a list or a newline-separated string. `deadline` is the RFC
3339 time a review of the stage is due. `reference` can hold a PR or commit
URL that is already recorded. Start and end times are RFC 3339. The
coordinator publishes associations by writing `session`, `terminal` and
`pane` on a stage; no daemon, socket or new service is involved.

To resolve the record from the environment, set `ZOE_WORKFLOW` to its path. A
coordinator that prefers Beads writes the same values as bead metadata instead.

## No workflow

With no bead, no record and no `ZOE_WORKFLOW`, the view falls back to an agent
overview grouped by Herdr space and tab. It shows each terminal's agent, status
and, where an explicit session id is available, the session's latest prompt and
tool. It does not invent stages or dependencies, and it does not claim that
terminals in one space are one workflow.

## Association states

| State | Meaning |
| --- | --- |
| `linked` | one stage names this terminal or session, and one terminal matches both |
| `missing` | the stage carries no explicit terminal or session |
| `stale` | the stage names a terminal or session that is not present now |
| `conflict` | two stages claim one terminal or session, or the terminal reports a different session |
| `unsupported` | a process with no agent session, such as CodeRabbit |

The same terminal or session claimed twice is a conflict for both stages,
following Beady-eye's rule. No activity is borrowed for a conflict. Adjacent
panes and matching working directories are never used as evidence.

## Focusing and opening the graph

`f` uses only the explicit association. For a Herdr app terminal it runs
`herdr-app do pane.focus --terminal <address>`; for a Herdr pane it runs
`herdr agent focus <pane>` or `herdr pane focus --pane <pane>`. With only an
`hc` terminal and no Herdr app or pane association, it says that focusing is
unsupported instead of targeting the currently focused pane.

`g` suspends the overview and runs the existing graph for the selected session:
`zoe --opencode --follow <ses_...>` for OpenCode, or
`zoe --provider <claude|codex> --follow <id>` otherwise. Leaving the graph
returns to the workflow overview and resumes its refresh.

## Safety and limits

- Every source read is local and read-only. No prompts, permissions, pane
  closes, tracker writes, commits, pushes or PR automation.
- The viewer sends nothing to a remote service. Transcript text is reduced to a
  one-line prompt, a tool name and a one-line task description per agent;
  process output and credentials are not copied into the overview.
- Session and process text is untrusted display data. Newlines are flattened,
  and long values are truncated by the renderer.
- Git and PR references are shown only when already recorded (`external_ref` or
  a record field). There is no network polling.
- Every external command (`bd export`, `herdr-app ls`, `herdr pane list`,
  `hc ls` and the `hc get` calls) is bounded. A read that does not finish
  within five seconds is killed, together with any process it spawned, and
  shown as a source error that says it timed out. `hc ls` and its `hc get`
  calls share one five second budget. The `f` focus command has the same
  limit. They run off the UI thread, so a slow command delays a refresh, not
  input.
- Live refresh re-reads the named sessions. On a large run this is more work
  than a persistent cache would be; `--refresh` trades freshness for cost.
- The lanes layout reduces transcript text further than the list: a lane shows
  an agent's description, tool states and times, and nothing else.
