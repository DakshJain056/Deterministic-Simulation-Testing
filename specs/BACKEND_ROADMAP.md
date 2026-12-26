# Backend worker roadmap

## Paste into a fresh project chat

> Follow specs/BACKEND_ROADMAP.md. Execute next, exactly one backend ticket. Run the reuse gate before coding. Verify it, leave a handover, push the ticket to GitHub and stop. No UI.

Replace “next” with an ID for a particular ticket. For a read-only check use “Preview next using specs/BACKEND_ROADMAP.md. Give me the ID, suggested model, scope and gates. Change nothing.”

Choose the model in the chat. The [board](STATUS.md#backend-queue) suggests Luna for the baseline, isolated Log Matching regression and final documentation. Use Sol by default for protocol, search, concurrency, runtime and cross-target work. These are recommendations. One worker owns the checkout at a time. Start a fresh chat per ticket. No prior chat or audit dump is needed.

## Quality interlude

Follow board order. [Q00](tickets/Q00.md) versions the local factory setup. [T28](tickets/T28.md) establishes the independent reference before any refactor. Then run [Q01](tickets/Q01.md) export coverage, [Q02](tickets/Q02.md) shared traversal, [Q03](tickets/Q03.md) ingestion, [Q04](tickets/Q04.md) bounded minimization, [Q05](tickets/Q05.md) memory measurements, [Q06](tickets/Q06.md) test cleanup and [Q07](tickets/Q07.md) independent audit. T29 waits for Q07. F02 stays with T51. Replay exit zero or matching hashes alone cannot certify correctness.

## Select one card

From the repository root, print the current row or first planned row.

```sh
awk -F ' *[|] *' '
  $2 ~ /^[QT][0-9][0-9]$/ && ($3=="ACTIVE" || $3=="BLOCKED") { current=$0; count++ }
  $3=="PLANNED" && !first { first=$0 }
  END { if (count>1) exit 2; print (current ? current : first) }
' specs/STATUS.md
```

- An empty result means no ordinary work remains. Multiple current rows mean stop and reconcile ownership. Resume ACTIVE only after the prior worker has stopped. For BLOCKED read its handover and resume only when the blocker is resolved. Never skip it silently.
- Open only the selected `specs/tickets/<ID>.md`. For an explicit ID check its row too. Reject DONE, conflicting ownership or any prerequisite lacking a DONE row. Check each dependency directly, for example `grep -F '| T21 |' specs/STATUS.md`. T63 requires explicit compaction selection. Otherwise leave it CONDITIONAL and disclose unbounded growth.
- For execution only, inspect `git status --short`, preserve existing edits and change just that row to ACTIVE before starting. State the ID, exact write set, regression and expected result. Never claim another ticket in this chat.

## Reuse gate

Execution only. Substitute the selected T or Q ID everywhere. After activation and the mandatory memory reads, **before any implementation, fixture, test or documentation edits**, run from the root with a relevant extended regular expression, for example:

```sh
python3 scripts/ticket_quality.py preflight T28 'check_key_status|reference_model|verify_prepared_ops'
```

1. The preflight flags up to six pairs of matching eight-line blocks in Rust files hit by your query. It misses renamed or structurally similar logic. Inspect matches in production, adapters, tests and helpers. Check callers and sibling runtimes. Search alternate names and behavior with `git grep -nE` and inspect relevant untracked files separately. A zero-hit search alone proves nothing. For Q00 inspect the pending workflow files as well as HEAD.
2. State a short plan **before editing**. Give the query, two candidate paths/symbols or the negative search evidence, reuse/extend/extract decision, reason for any new abstraction or deliberate duplicate, affected callers, regression, estimated production and test lines. If the behavior already exists, test it and avoid rebuilding it. If safe reuse requires another scope, stop and record the blocker.
3. The query receipt stays under Git metadata for the ticket and HEAD. Resume interrupted work with that receipt and the original plan. Never recreate a missing baseline over existing edits. Q00 alone inventories pre-existing setup changes. A receipt proves a search ran. The worker and reviewer must assess the findings.

## Execution

1. Follow [AGENTS.md](../AGENTS.md), including both memory ledgers, locked contracts and the last two handovers. Extract those with `awk '/^## Handover / {a=b;b=NR} END {print a+0}' docs/memory/HANDOVER.md` then read from that line onward. Read applicable V2 and version contracts. Search for relevant symbols before opening large files. The [combined plan](BACKEND_REMEDIATION.md) is for audit lookup only. Cards own execution scope and gates. Stop on conflicting instructions or missing scope.
2. Complete the [reuse gate](#reuse-gate). Write only the card’s listed paths plus its own card, its board row and the three memory documents. Q00 alone may add the pending board rows and workflow files listed on its card. T67 results are limited to the manifest and generated evidence. Keep UI, deployment and unrelated cleanup out. Record contract changes before producers. If the necessary contract file is outside scope, block and report it.
3. Reproduce first. Save the smallest failing input, command, seed/config, exit and expected behavior. For a suspected risk record what actually happened. Retain a regression even if the behavior proves sound. For evidence or documentation cards verify against primary artifacts. No invented measurements or weakened assertions.
4. Run the card gate **and** the checks below. Inspect the final diff including untracked files against the initial state. Keep full logs locally and return just the relevant output. Capture exit codes before filtering logs.
5. Complete the [diff review](#diff-review). Update decisions and gotchas concisely, recording when no new issue arose. Append a handover headed `## Handover — <ID>` with files, regression, exact commands, exits, real gate summary, evidence paths, remaining uncertainty and next action. Mark DONE last and only on full success. Otherwise leave BLOCKED with the precise missing evidence or decision. On the same failure twice without progress use `$debug-stuck`. If unresolved, hand off the same ID with the minimal reproduction.
6. Deliver each verified DONE ticket to GitHub automatically unless the user explicitly requests local-only work. Report ID, verification, commit SHA, remote confirmation and open risks. Stop after one ticket.

### Diff review

After focused and mechanical checks, stage the scoped implementation by explicit path for inspection. Run `python3 scripts/ticket_quality.py report <ID>` and inspect `git diff --cached` against HEAD. Review all new functions and types against existing implementations. Search for distinctive branches, repeated algorithms, model-specific copies and test setup. Review fixtures longer than 100 lines for shared builders. Intentional reference independence is valid. Never weaken assertions or compress code to avoid review.

Append these literal single-line fields to the latest handover, with concrete evidence in each. Use at least 12 characters of evidence per field. The gate checks field presence and length, not the truth of a review.

- Reuse: actual query, inspected symbols, reuse decision and reasons for new abstractions.
- Diff: production and test additions/deletions separately, scope and corrected estimates for mixed files.
- Duplication: matches compared, what was shared or removed, justification for retained copies and long fixtures.
- Safety: behavior preserved, regression results and whether Raft safety or Oracle semantics changed.

Additional fields apply cumulatively. Above 300 production additions include `- Size rationale: ...`. Above 500 or for any Raft safety or Oracle semantic change include `- Independent review: ...` with a separate reviewer's identity, reviewed diff, findings and resolution. Q02 and production edits in raft-core or oracle trigger this conservatively. Above 1,000 include `- Decomposition: ...` with a split decision and rationale. Reassess before coding if the estimate crosses a threshold. These are review triggers. Use the higher of measured and corrected counts. A separate reviewer works sequentially on the same diff. Never self-approve. If unavailable, leave BLOCKED for review.

After the handover and provisional DONE row, stage the remaining scoped files. Run `python3 scripts/ticket_quality.py check <ID>` even for local-only work. On failure restore the open state and fix the cause. The shipping script repeats this check. The mechanical gate remains mandatory and works in snapshots without Git metadata.

### GitHub delivery

- Before activating work, compare local main with `git ls-remote origin refs/heads/main`. Resolve any pending delivery first. Never start a new ticket on top of an unconfirmed commit. Expect the project repository on GitHub at `DakshJain056/Deterministic-Simulation-Testing`. Stop on an unexpected remote, branch or existing staged work.
- After all gates and the handover, stage only this ticket's changes by explicit path. Include its card if new, the status row and all three memory updates. Review `git diff --cached` against the starting state. Isolate unrelated hunks with selective staging. Never stage the whole checkout. If changes cannot be separated, stop and report the conflict.
- Run `./scripts/ship_ticket.sh <ID> "short summary"` with the actual ID. It rechecks the staged snapshot, commits once and pushes to origin/main. Require SHIPPED with the matching SHA. No pushes for previews, blocked tickets or failed checks.
- If the gate fails before commit, correct the local DONE row, record the failure and reverify before retrying. If push or confirmation fails after commit, report DELIVERY PENDING and the SHA. Check the remote first. If it already matches, delivery succeeded. If it still equals the verified commit's parent, retry only `git push origin <verified-SHA>:refs/heads/main` and compare the remote SHA again. Otherwise stop for reconciliation. Never force-push, auto-rebase or duplicate the commit.

### Required checks

- Test each touched crate with `cargo test --locked -p <crate>`. For stack/search limits add `cargo test --locked --release -p oracle`. Run process tests serially in fresh directories with ephemeral ports and verify cleanup on failure.
- Always require `./scripts/gate_ticket.sh` exit 0. After dependency or feature changes also run `cargo test --locked --workspace`.
- For kernel, Raft core, oracle or recorder changes run `./scripts/check_determinism.sh 42 apocalypse 30s`. Before T40 this covers only the CLI trace digest. After T39 execute actual WASM parity for every execution-affecting change. Compilation alone cannot pass parity.
- At a pass boundary check its [exit decision](BACKEND_REMEDIATION.md#passes-and-exit-decisions). Historical results cannot certify new behavior. T67 owns release qualification.
