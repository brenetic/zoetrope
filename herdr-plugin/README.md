# zoetrope in Herdr

[Herdr](https://herdr.dev) runs coding agents in panes and knows which session
each pane is running. This plugin asks it, then opens that session in `zoe` as
a live flow graph, without you naming a file or an id. Claude Code and Codex
panes both work.

## Installation

```bash
herdr integration install claude          # and/or: herdr integration install codex
herdr plugin install furkankly/zoetrope/herdr-plugin
herdr plugin action invoke setup-keys --plugin furkankly.zoetrope
```

**The integration** is what makes the rest possible. It adds a `SessionStart`
hook to the agent, so Herdr learns the native session id of whatever runs in a
pane. Without it Herdr knows a pane holds Claude Code but not which session,
and the plugin has nothing to open. An agent already running when you install
it never reports one, so start it again. `herdr integration status` lists what
is installed.

**The plugin install** checks that a `zoe` new enough to open a session by id
is on `PATH`, and installs one with Homebrew or cargo when it is missing. An
older `zoe` is reported with the upgrade commands, never replaced. `jq` is
needed as well.

**The key step** writes one marked block into your Herdr config, since plugins
cannot ship keys in their manifest. It backs the file up first, never takes a
key you already use, and reloads Herdr. `remove-keys` deletes the block again.

## Usage

Focus an agent pane and press `prefix+shift+z`, where `prefix` is `ctrl+b`
unless you changed it. The graph opens over the pane and follows the session
live. Press `q` in the graph to close it, or the same key again, so one key
both opens and puts away.

Where it opens is a preference you make once, so `setup-keys` binds one key and
writes the other two placements into the same block as comments:

| Placement | Bound to | Use it when |
| --- | --- | --- |
| overlay | `prefix+shift+z` | a glance. Takes the tab, restores your focus and zoom on close |
| split | commented | both on screen. Splits the agent pane, so the graph gets half of it |
| tab | commented | keeping it open. Full area, one tab switch from the agent |

To switch, uncomment one in your Herdr config, or point the live binding at
`open-split` or `open-tab`, then run `herdr server reload-config`. To use your
own keys instead, skip `setup-keys` and bind the actions yourself:

```toml
[[keys.command]]
key = "prefix+shift+z"
type = "plugin_action"
command = "furkankly.zoetrope.open"
description = "zoetrope: session graph (overlay)"
```

`setup-keys` also binds `prefix+shift+w` to the workflow overview below.

The actions also run from the command line, with or without a key:

```bash
herdr plugin action invoke open --plugin furkankly.zoetrope
herdr plugin action invoke open-split --plugin furkankly.zoetrope
herdr plugin action invoke open-tab --plugin furkankly.zoetrope
herdr plugin action invoke open-workflow --plugin furkankly.zoetrope
```

## Workflow overview

`prefix+shift+w` opens `zoe workflow` in its own tab, for the run the focused
pane belongs to. The run is joined on metadata a coordinator already records: a
root Beads issue whose `worktree` is the pane's working directory. Nothing is
inferred from the directory alone.

| Situation | What opens |
| --- | --- |
| a root issue records this directory as its `worktree`, or failing that its `repository` | `zoe workflow <bead> --tracker <workspace> --worktree <dir>` |
| `ZOE_WORKFLOW_BEAD` is set | that run |
| no run for this directory, or no tracker | `zoe workflow`, which groups agents by Herdr place and claims no dependencies |

Two environment variables override discovery, which is what a run on a
dedicated tracker needs: `ZOE_WORKFLOW_BEAD` names the run root, and
`ZOE_WORKFLOW_TRACKER` (or `BEADS_DIR`) names the Beads workspace. Export them
in the panes a run uses, or the tab falls back to the agent overview.

The tab stays until you close it, and the same key closes it. Inside it, `g`
opens the selected stage's session graph and `f` focuses its terminal.

## When it cannot open a session

The pane says why and waits for you to press enter, rather than closing on you:

| Herdr reports | What you see |
| --- | --- |
| an id for a `claude` or `codex` pane | the graph |
| an agent but no session id | how to install the integration, and why the agent has to be restarted |
| no agent in the pane | a line saying to focus an agent pane |
| an agent zoetrope does not read | the same, naming the agent |

There is no fallback through the working directory. Herdr knows the session, so
the plugin uses it or says what it got instead.

## Keys inside the graph

Herdr sees the prefix chord first and everything else reaches the pane, in
every placement. So zoetrope keeps its own keys (`q`, `?`, `space`, arrows,
`hjkl`, `+` and `-`, `[` and `]`, `g` and `G`) and Herdr keeps `prefix+...`.
Press `?` in the graph for the full map.

---

How the bridge is built, why it is versioned the way it is, and the Herdr API
it reads: [`docs/HERDR-PLUGIN.md`](../docs/HERDR-PLUGIN.md).
