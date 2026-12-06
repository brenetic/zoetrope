#!/usr/bin/env bash
# Pane command: resolve the Beads run the pane this was opened from belongs to,
# and run `zoe workflow` on it.
#
# The run is never guessed. It is joined on the metadata a coordinator already
# records: a root issue whose `worktree` (or, failing that, `repository`) is the
# focused pane's working directory. With no such issue, or no tracker, the pane
# says so and opens the agent overview, which claims no dependencies.
#
# Explicit overrides win over discovery: ZOE_WORKFLOW_BEAD names the run root,
# and ZOE_WORKFLOW_TRACKER or BEADS_DIR names a workspace outside the pane's
# directory. That is what a run on a dedicated tracker uses.
set -euo pipefail

die() {
  printf '\n  %s\n\n' "$*" >&2
  read -r -p '  press enter to close ' _ || true
  exit 1
}

command -v zoe >/dev/null 2>&1 || die "zoe is not on PATH (brew install furkankly/tap/zoetrope, or cargo install zoetrope)"
command -v jq >/dev/null 2>&1 || die "jq is not on PATH, and the plugin reads JSON with it"
zoe_help=$(zoe --help 2>/dev/null || true)
case "$zoe_help" in
  *workflow*) ;;
  *) die "this zoe has no workflow overview. Upgrade it (brew upgrade furkankly/tap/zoetrope, or cargo install zoetrope --force)." ;;
esac

ctx="${HERDR_PLUGIN_CONTEXT_JSON:-{\}}"
cwd=$(printf '%s' "$ctx" | jq -r '.focused_pane_cwd // empty')
[ -n "$cwd" ] || cwd=$PWD

bead="${ZOE_WORKFLOW_BEAD:-}"
tracker=""

if command -v bd >/dev/null 2>&1; then
  path="${ZOE_WORKFLOW_TRACKER:-${BEADS_DIR:-}}"
  if [ -z "$path" ]; then
    where=$(cd "$cwd" 2>/dev/null && bd where --json 2>/dev/null || true)
    path=$(printf '%s' "$where" | jq -r '.path // empty' 2>/dev/null || true)
  fi
  # `bd -C` and `zoe --tracker` both want the directory holding `.beads`.
  case "$path" in
    */.beads) tracker=${path%/.beads} ;;
    "") ;;
    *) tracker=$path ;;
  esac
fi

if [ -z "$bead" ] && [ -n "$tracker" ]; then
  # A root issue is one with no parent-child dependency, so a stage bead is
  # never mistaken for a run. The most recently touched run wins when a
  # directory holds several.
  pick=$(bd --readonly -C "$tracker" export 2>/dev/null | jq -s -r --arg cwd "$cwd" '
    (if (length == 1 and (.[0] | type) == "array") then .[0] else . end)
    | map(. as $i
          | (($i.metadata // {}) | if type == "string" then (fromjson? // {}) else . end) as $m
          | select(($m.worktree? // "") == $cwd or ($m.repository? // "") == $cwd))
    | map(select(([.dependencies[]?] | map(select(.type == "parent-child")) | length) == 0))
    | sort_by(.updated_at // .created_at // "")
    | reverse
    | .[0] // empty
    | [.id, (.title // ""), (.status // "unknown")] | @tsv
  ' 2>/dev/null || true)
  if [ -n "$pick" ]; then
    IFS=$'\t' read -r bead title status <<<"$pick"
    printf '  run %s  %s  [%s]\n' "$bead" "$title" "$status"
  fi
fi

args=(workflow)
[ -n "$bead" ] && args+=("$bead")
[ -n "$tracker" ] && args+=(--tracker "$tracker")
[ -n "$cwd" ] && args+=(--worktree "$cwd")

if [ -z "$bead" ]; then
  printf '  no Beads run recorded for %s; showing agents grouped by Herdr place\n' "$cwd"
fi

zoe "${args[@]}" || die "zoe exited with status $? (zoe ${args[*]})"
