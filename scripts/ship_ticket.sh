
#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 2 ]]; then
  echo "Usage: ./scripts/ship_ticket.sh <TXX> \"<short commit summary>\""
  exit 1
fi

TICKET_ID="$1"
shift
SUMMARY="$*"

./scripts/gate_ticket.sh

if [[ -z "$(git status --porcelain)" ]]; then
  echo "Nothing to commit for ${TICKET_ID}."
  exit 0
fi

git add -A
git commit -m "feat(${TICKET_ID}): ${SUMMARY}"
git pull --rebase origin main
git push -u origin main

echo "SHIPPED: ${TICKET_ID} committed and pushed to origin/main."
