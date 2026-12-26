#!/usr/bin/env bash
set -euo pipefail

fail() { echo "Delivery stopped: $*" >&2; exit 1; }
[[ $# == 2 && $1 =~ ^(T(2[1-9]|[3-5][0-9]|6[0-8])|Q0[0-7])$ && -n $2 ]] ||
  fail 'Usage: ./scripts/ship_ticket.sh TNN "summary" (backend T21–T68 or Q00–Q07, stage ticket files first)'
ticket=$1
cd "$(git rev-parse --show-toplevel)"
[[ $(git branch --show-current) == main ]] || fail 'Expected main'
remote_head() { git ls-remote --exit-code origin refs/heads/main | cut -f1; }
base=$(git rev-parse HEAD)
[[ $(remote_head) == "$base" ]] || fail 'Local and remote main differ. Review pending delivery before continuing.'
tree=$(git write-tree)
python3 scripts/ticket_quality.py check "$ticket"
card="specs/tickets/$ticket.md"
# Prefer the original scope, even if the worker edited the card.
scope=$(git show "HEAD:$card" 2>/dev/null || git show ":$card")
allowed=(specs/STATUS.md docs/memory/{HANDOVER,DECISIONS,WORKAROUNDS_AND_GOTCHAS}.md "$card")
while IFS= read -r path; do allowed+=("$path"); done < <(
  printf '%s\n' "$scope" | awk -F '`' '/^\*\*Scope\*\* — / {for(i=2;i<=NF;i+=2) print $i}'
)
(( ${#allowed[@]} > 5 )) || fail 'Missing card scope'
while IFS= read -r -d '' path; do
  ok=no
  for item in "${allowed[@]}"; do
    if [[ $path == "$item" || ( $item == */ && $path == "$item"* ) ]]; then ok=yes; break; fi
  done
  [[ $ok == yes ]] || fail "Out of scope: $path"
done < <(git diff --no-renames --name-only -z "$base" "$tree")
for path in "${allowed[@]:0:4}"; do
  git diff --quiet "$base" "$tree" -- "$path" && fail "Missing staged update: $path"
done
git show "$tree:specs/STATUS.md" | grep -F "| $ticket | DONE |" >/dev/null || fail 'Missing DONE row'
git show "$tree:docs/memory/HANDOVER.md" | grep -E "^## Handover — $ticket([ :]|$)" >/dev/null || fail 'Missing handover'

# Run the final gate on exactly the staged snapshot, without unrelated worktree edits.
snapshot=$(mktemp -d)
trap 'rm -rf -- "$snapshot"' EXIT
git checkout-index --all --prefix="$snapshot/"
(cd "$snapshot" && ./scripts/gate_ticket.sh)
[[ $(git write-tree) == "$tree" && $(git rev-parse HEAD) == "$base" && $(git branch --show-current) == main ]] ||
  fail 'Index or branch changed during verification'
git commit -m "feat($ticket): $2"
commit=$(git rev-parse HEAD)
[[ $(git rev-parse "$commit^{tree}") == "$tree" && $(git rev-parse "$commit^") == "$base" ]] ||
  fail 'Commit differs from verified snapshot'
git push origin "$commit:refs/heads/main"
[[ $(remote_head) == "$commit" ]] || fail "Confirm pending delivery of $commit"
echo "SHIPPED: $ticket $commit on origin/main"
