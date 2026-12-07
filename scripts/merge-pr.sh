#!/usr/bin/env bash
# Merge a PR the way this account's rules require, in one command.
#
#   scripts/merge-pr.sh              # infer the PR from the current branch
#   scripts/merge-pr.sh 18           # explicit
#   scripts/merge-pr.sh --preflight  # check only, never merge
#
# The checks are not ceremony. Each one is here because skipping it has cost
# something before:
#
#   * **local vs remote** -- a merge takes the *remote* head. If the local branch
#     is ahead, the work you verified is not the work that lands.
#   * **the gate, twice** -- green on a branch does not mean green after the
#     merge. A base that moved underneath you is exactly the case a branch-only
#     run cannot see.
#   * **machine-local files** -- .gitignore protects nothing on a branch cut
#     before the ignore rule existed, and this is the last moment to catch one.
#   * **merge commit, never squash** -- the split history is the artefact. A
#     squash throws away the sequence a reviewer reads.
#   * **the branch survives** -- never delete a branch someone may hold.
#
# Portable on purpose: no repo-specific paths, everything below is either
# detected or overridable. Copy it into any repo. See ~/.claude/rules/pr-merge.md
#
# Knobs, all optional:
#   GATE_CMD        command that must pass (default: detected, see gate_command)
#   LOCAL_PATTERNS  ERE of paths that must never be tracked
#   SKIP_LINKS=1    skip the markdown link check
set -euo pipefail

PREFLIGHT_ONLY=0
PR=""
for arg in "$@"; do
  case "$arg" in
    --preflight|--preflight-only|--check) PREFLIGHT_ONLY=1 ;;
    -h|--help) sed -n '2,28p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) PR="$arg" ;;
  esac
done

cd "$(git rev-parse --show-toplevel)"

RED=$'\033[31m'; GREEN=$'\033[32m'; YELLOW=$'\033[33m'; DIM=$'\033[2m'; OFF=$'\033[0m'
step()  { printf '%s==>%s %s\n' "$DIM" "$OFF" "$1"; }
ok()    { printf '  %s✓%s %s\n' "$GREEN" "$OFF" "$1"; }
warn()  { printf '  %s!%s %s\n' "$YELLOW" "$OFF" "$1"; }
die()   { printf '  %s✗ %s%s\n' "$RED" "$1" "$OFF" >&2; exit 1; }

# ---------------------------------------------------------------- what to run

# One field out of a JSON object on stdin. `jq` is not assumed; python3 is
# already required by every repo this runs in.
gh_field() {
  python3 -c 'import json,sys; print(json.load(sys.stdin).get(sys.argv[1], ""))' "$1"
}

gate_command() {
  [ -n "${GATE_CMD:-}" ] && { echo "$GATE_CMD"; return; }
  if [ -f Makefile ] && grep -qE '^check:' Makefile;   then echo "make check"; return; fi
  if [ -f Makefile ] && grep -qE '^test:' Makefile;    then echo "make test";  return; fi
  if [ -f package.json ] && grep -q '"test"' package.json; then echo "npm test"; return; fi
  if [ -f pyproject.toml ];                            then echo "pytest -q";  return; fi
  echo ""
}

# Paths that belong to a working copy and must never reach the remote. `.mcp.json`
# is here rather than only in .gitignore because it carries an operator token and
# the documentation tells you to create it by copying a tracked example -- which
# is the shape of mistake an ignore rule cut after the fact does not cover.
PATTERNS="${LOCAL_PATTERNS:-(^|/)[^/]+\.local\.md\$|(^|/)\.claude/prompts/|(^|/)\.env\$|(^|/)\.mcp\.json\$}"

# ------------------------------------------------------------------- identity

command -v gh >/dev/null || die "gh is not installed"
REMOTE_URL="$(git remote get-url origin 2>/dev/null)" || die "no 'origin' remote"
# Strip `.git` in its own expression rather than as an optional group. ERE has no
# lazy quantifier -- `[^/]+?` reads as "one or more, optionally", still greedy --
# so the one-expression version silently yielded `owner/repo.git` and every merge
# 404'd. Handles scp, https and ssh:// forms.
SLUG="$(printf '%s' "$REMOTE_URL" | sed -E 's#\.git$##; s#^.*[:/]([^/]+/[^/]+)$#\1#')"
case "$SLUG" in
  */*) : ;;
  *) die "could not read owner/repo from $REMOTE_URL (got '$SLUG')" ;;
esac

BRANCH="$(git rev-parse --abbrev-ref HEAD)"
if [ -z "$PR" ]; then
  # --json avoids `gh pr view`'s plain path, which fails on repos where
  # Projects (classic) is deprecated -- see ~/.claude/rules/pr-merge.md
  PR="$(gh pr list --head "$BRANCH" --state open --json number --jq '.[0].number' 2>/dev/null || true)"
  [ -n "$PR" ] && [ "$PR" != "null" ] || die "no open PR for branch '$BRANCH'; pass a number"
fi

# --json, never the plain form: `gh pr view` without it goes through a GraphQL
# path that errors on repos where Projects (classic) is deprecated.
META="$(gh pr view "$PR" --json state,mergeable,mergeStateStatus,headRefName,baseRefName,title)"
STATE="$(     printf '%s' "$META" | gh_field state)"
MERGEABLE="$( printf '%s' "$META" | gh_field mergeable)"
MERGESTATE="$(printf '%s' "$META" | gh_field mergeStateStatus)"
HEAD="$(      printf '%s' "$META" | gh_field headRefName)"
BASE="$(      printf '%s' "$META" | gh_field baseRefName)"
TITLE="$(     printf '%s' "$META" | gh_field title)"

echo
printf '%sPR #%s%s  %s\n' "$GREEN" "$PR" "$OFF" "$TITLE"
printf '%s%s -> %s%s\n\n' "$DIM" "$HEAD" "$BASE" "$OFF"

# ------------------------------------------------------------------ preflight

step "Preflight"

[ "$STATE" = "OPEN" ] || die "PR is $STATE, not OPEN"
ok "PR is open"

[ "$BRANCH" = "$HEAD" ] || die "on branch '$BRANCH' but the PR's head is '$HEAD'"
ok "on the PR's head branch"

# Untracked files count. The gate runs against the *working tree*, not against
# what the PR contains, so an untracked file decides the result of a PR that does
# not contain it -- `ruff format --check .` reads every Python file it finds, and
# a stray one turns somebody else's work in progress into this PR's verdict.
# `--untracked-files=no` hid exactly that and let a merge get as far as the gate.
#
# Not noisy: git already excludes anything .gitignore covers, so what is left is
# precisely the set the gate will see. ALLOW_DIRTY=1 overrides, and owns it.
DIRTY="$(git status --porcelain)"
if [ -n "$DIRTY" ] && [ "${ALLOW_DIRTY:-0}" != "1" ]; then
  printf '%s\n' "$DIRTY" | sed 's/^/      /' >&2
  die "the working tree is not clean (above).

    The gate runs against this tree, so these decide the result of a PR that
    does not contain them. Commit them, stash them, or add them to .gitignore.
    If they are someone else's work in progress, leave them alone and merge
    later -- ALLOW_DIRTY=1 skips this check and owns whatever the gate then says."
fi
ok "working tree clean"

git fetch --quiet origin
LOCAL="$(git rev-parse HEAD)"
REMOTE="$(git rev-parse "origin/${HEAD}" 2>/dev/null)" || die "origin/${HEAD} does not exist; push first"
if [ "$LOCAL" != "$REMOTE" ]; then
  die "local ${LOCAL:0:8} != origin ${REMOTE:0:8}. A merge takes the remote head, so
    what you verified is not what would land. Push, or investigate the drift --
    local is the source of truth, and the divergent branch is kept, never discarded."
fi
ok "local matches origin (${LOCAL:0:8})"

# GitHub computes mergeability asynchronously and answers UNKNOWN until it has.
# A push immediately before a merge is the normal case, so treating UNKNOWN as a
# warning made this check advisory almost every time it ran -- a check that never
# fires. Poll instead, and only give up after a bounded wait.
for _ in 1 2 3 4 5 6 7 8 9 10; do
  [ "$MERGEABLE" != "UNKNOWN" ] && break
  sleep 2
  MERGEABLE="$(gh pr view "$PR" --json mergeable | gh_field mergeable)"
  MERGESTATE="$(gh pr view "$PR" --json mergeStateStatus | gh_field mergeStateStatus)"
done
case "$MERGEABLE" in
  MERGEABLE) ok "GitHub reports it mergeable ($MERGESTATE)" ;;
  CONFLICTING)
    die "PR has conflicts. Resolve by merging the base in -- never by discarding
    the other side, and keep the divergent branch." ;;
  *) die "mergeable is still '$MERGEABLE' ($MERGESTATE) after 20s. Not merging on
    an unknown state -- re-run once GitHub has computed it." ;;
esac

TRACKED_LOCAL="$(git ls-files | grep -E "$PATTERNS" || true)"
if [ -n "$TRACKED_LOCAL" ]; then
  printf '%s\n' "$TRACKED_LOCAL" | sed 's/^/      /' >&2
  die "machine-local files are tracked (above). git rm --cached them before merging."
fi
ok "no machine-local files tracked"

if [ "${SKIP_LINKS:-0}" != "1" ]; then
  BROKEN=""
  while IFS= read -r md; do
    [ -f "$md" ] || continue
    dir="$(dirname "$md")"
    while IFS= read -r link; do
      [ -n "$link" ] || continue
      target="${link%%#*}"
      [ -n "$target" ] || continue
      [ -e "${dir}/${target}" ] || BROKEN="${BROKEN}${md} -> ${link}"$'\n'
    done < <(grep -oE '\]\([^)]+\)' "$md" 2>/dev/null \
             | sed -E 's/^\]\((.*)\)$/\1/' \
             | grep -vE '^(https?:|mailto:|#)' || true)
  done < <(git ls-files '*.md')
  if [ -n "$BROKEN" ]; then
    printf '%s' "$BROKEN" | sed 's/^/      /' >&2
    die "broken relative links (above)"
  fi
  ok "relative markdown links resolve"
fi

GATE="$(gate_command)"
if [ -z "$GATE" ]; then
  warn "no gate command detected; set GATE_CMD to make this check real"
else
  step "Gate on the branch: $GATE"
  eval "$GATE" || die "the gate failed on the branch. Nothing was merged."
  ok "gate green on ${HEAD}"
fi

if [ "$PREFLIGHT_ONLY" = "1" ]; then
  echo; printf '%sPreflight passed. Nothing merged (--preflight).%s\n\n' "$GREEN" "$OFF"
  exit 0
fi

# ---------------------------------------------------------------------- merge

step "Merging #$PR into $BASE"

# `gh pr merge` goes through a GraphQL path that fails outright on repos where
# Projects (classic) is deprecated -- and it fails *without* merging, which reads
# like a merge that half-happened. The REST endpoint has no such dependency.
MERGE_OUT="$(gh api --method PUT "repos/${SLUG}/pulls/${PR}/merge" \
  -f merge_method=merge \
  -f commit_title="${TITLE} (#${PR})" 2>&1)" || die "merge failed: $MERGE_OUT"

MERGE_SHA="$(printf '%s' "$MERGE_OUT" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("sha",""))' 2>/dev/null || true)"
[ -n "$MERGE_SHA" ] || die "merge returned no sha: $MERGE_OUT"
ok "merged as ${MERGE_SHA:0:8}"

# -------------------------------------------------------------- after merging

step "Postflight"

git checkout --quiet "$BASE"
git pull --quiet --ff-only origin "$BASE" || die "could not fast-forward $BASE"
ok "$BASE updated to $(git rev-parse --short HEAD)"

PARENTS="$(git rev-list --parents -n 1 HEAD | wc -w)"
if [ "$PARENTS" -ge 3 ]; then
  ok "it is a merge commit, so the split history survived"
else
  warn "HEAD has one parent -- this looks squashed, not merged. Check the repo's merge settings."
fi

if git show-ref --quiet "refs/heads/${HEAD}"; then
  ok "local branch '${HEAD}' preserved"
else
  warn "local branch '${HEAD}' is gone"
fi
if git ls-remote --exit-code --heads origin "$HEAD" >/dev/null 2>&1; then
  ok "remote branch '${HEAD}' preserved"
else
  warn "remote branch '${HEAD}' was deleted by GitHub's auto-delete setting"
fi

TRACKED_LOCAL="$(git ls-files | grep -E "$PATTERNS" || true)"
[ -z "$TRACKED_LOCAL" ] || die "machine-local files are tracked on ${BASE} after the merge"
ok "no machine-local files on $BASE"

if [ -n "$GATE" ]; then
  step "Gate on merged $BASE: $GATE"
  # This is the run that a branch-only check cannot replace. It cannot be undone
  # if it fails -- the point is to find out now rather than from someone else.
  if eval "$GATE"; then
    ok "gate green on merged $BASE"
  else
    echo
    die "THE GATE FAILS ON MERGED ${BASE}. The merge is already in. Fix forward now:
    the base moved under this branch and the branch-only run could not see it."
  fi
fi

echo
printf '%sMerged #%s as %s. %s is green.%s\n\n' "$GREEN" "$PR" "${MERGE_SHA:0:8}" "$BASE" "$OFF"
