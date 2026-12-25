---
trigger: glob
globs: "crates/raft-core/**/*.rs"
description: "Core Raft safety invariants, 1-based log indexing conventions, ReadIndex quorum confirmation, and BugConfig isolation."
---
# Raft Protocol & Bug Isolation Rules
1. **1-Based Log Indexing:** Index `0` is the sentinel (term `0`). The first real log entry is at `LogIndex = 1`. Keep helper methods `last_log_index()`, `last_log_term()`, and `term_at(idx)` crystal clear to prevent off-by-one panics.
2. **Strict Commit Rule:** A leader may advance `commit_index` to `N` ONLY if:
   - `N > commit_index`, AND
   - a majority of nodes have `match_index[i] >= N`, AND
   - `log[N].term == current_term` (UNLESS `self.bugs.figure8 == true`).
3. **Persist-Before-Reply Ordering:** Emit `Effect::Persist` followed by `Effect::Fsync` BEFORE emitting `RequestVoteReply { vote_granted: true }` or `AppendEntriesReply { success: true }` (UNLESS `self.bugs.missing_fsync_vote == true`, in which case omit `Effect::Fsync` on votes).
4. **Term Regression Guard:** Whenever ANY RPC arrives with `rpc.term > current_term`, immediately update `current_term = rpc.term`, set `voted_for = None`, revert to `Role::Follower`, and persist. Whenever `rpc.term < current_term`, reject the RPC (UNLESS `self.bugs.missing_term_guard == true` on `AppendEntries`).
5. **Linearizable Reads (`ReadIndex`):** On `KvCommand::Get`, leader records `read_idx = commit_index`, initiates a quorum heartbeat round to confirm it is still leader, waits until `last_applied >= read_idx`, then replies (UNLESS `self.bugs.stale_leader_read == true`, in which case reply immediately from local KV map).
6. **Bug Isolation:** All 5 historical bugs MUST remain strictly gated behind `self.bugs.<flag>` booleans (all `false` by default).
