# chaos-sim Software Factory Operator Guide (Helium & Hydrogen Edition)

This factory is specifically engineered so **Helium** and **Hydrogen** in Google Antigravity can build a production-grade Rust DST + Raft project cleanly—without context overload, architectural drift, or silent bugs.

---

## 1. Quick Setup (Inside Your GitHub Repo)

1. Extract this ZIP directly into your cloned GitHub repository root:
   ```bash
   unzip chaos-sim-factory.zip -d .
   chmod +x scripts/*.sh
   cargo check --workspace
   ```
2. Open the folder in **Google Antigravity**.
3. Open Antigravity's **Customizations** (or **Plugins -> Installed -> Skills & Rules**) and verify:
   - **Rules (5):** `memory-and-decisions`, `determinism-guard`, `raft-protocol-invariants`, `viewer-standards`, `ticket-audit-rubric`
   - **Skills (6):** `/work-ticket`, `/debug-stuck`, `/log-decision`, `/verify-determinism`, `/run-mutation-bench`, `/shrink-failure`
4. Commit the factory skeleton to Git before running your first agent (`git add . && git commit -m "chore: initialize software factory"`).

---

## 2. Why This Factory Works Well With Helium & Hydrogen

Smaller/faster models struggle when given giant prompts like *"Build Raft"*. This factory neutralizes every failure mode:

- **14 Atomic Tickets (`specs/tickets/T00.md`..`T13.md`):** Each ticket touches only 1–3 files and has exact acceptance tests. Start a **fresh Antigravity chat session per ticket** so context stays crisp and focused!
- **Locked Contracts (`specs/contracts.md`):** Exact Rust types & JSON schema are frozen upfront so agents never invent conflicting enums across crates.
- **Compiler-Enforced Guardrails (`clippy.toml` + `scripts/gate_ticket.sh`):** Determinism (`HashMap`, `Instant`, `thread_rng`) and Sans-IO boundaries fail the build mechanically instead of relying on model memory.
- **Persistent Institutional Memory (`docs/memory/`):**
  - `DECISIONS.md` — explains *why* every non-obvious choice was made (ADRs).
  - `WORKAROUNDS_AND_GOTCHAS.md` — logs every bug/compiler fight/workaround + a bold **Rule for Future Agents**.
  - `HANDOVER.md` — relay baton summarizing exact repo state & test outputs after each ticket.

---

## 3. Model Routing & Parallel Wave Map

Use **Helium** for well-specified mechanical/infrastructure tickets and **Hydrogen** for subtle distributed-systems algorithms (Raft consensus, linearizability DFS, delta debugging, real TCP runtime):

| Wave | Tickets (Can Run in Parallel Tabs) | Recommended Model |
| :--- | :--- | :--- |
| **Wave 0** | `T00` (Shared Contracts) | **Helium** |
| **Wave 1** | `T01` (Event Kernel) -> then `T02` (Net/Disk) **║** `T03` (Raft Election) | `T01`/`T02`: **Helium** · `T03`: **Hydrogen** |
| **Wave 2** | `T04` (Log Replication) -> `T05` (KV + ReadIndex) | **Hydrogen** |
| **Wave 3** | `T06` (Chaos Profiles) **║** `T07` (White-Box Oracle) **║** `T12` (HTML Viewer) | **Helium** (all 3 can run concurrently!) |
| **Wave 4** | `T08` (Linearizability Checker) -> `T09` (Delta Shrinker) | **Hydrogen** |
| **Wave 5** | `T10` (Fuzz/Mutation CLI) **║** `T11` (Real TCP Runtime) | `T10`: **Helium** · `T11`: **Hydrogen** |
| **Wave 6** | `T13` (10k Seeds, Mutation Suite, Sample Traces, README) | **Hydrogen** |

*(Tip: Always `git commit` after each green ticket! That gives you instant rollback checkpoints if a later agent ever makes a messy edit.)*

---

## 4. Copy-Paste Kickoff Prompts

### Starting Any Ticket (Fresh Chat Session)
> `/work-ticket` Execute `specs/tickets/T00.md`. Read `docs/memory/` and `specs/contracts.md` first, run `./scripts/gate_ticket.sh` before finishing, and update `DECISIONS.md`, `WORKAROUNDS_AND_GOTCHAS.md`, `HANDOVER.md`, and `specs/STATUS.md`.

### Parallel Wave Example (Wave 3 — 3 Tabs)
- **Tab 1 (Helium):** `/work-ticket Execute specs/tickets/T06.md. Own ONLY crates/sim-kernel.`
- **Tab 2 (Helium):** `/work-ticket Execute specs/tickets/T07.md. Own ONLY crates/oracle/src/raft_invariants.rs and trace.rs.`
- **Tab 3 (Helium):** `/work-ticket Execute specs/tickets/T12.md. Own ONLY viewer/index.html.`

### When an Agent Gets Stuck (>2 Failed Attempts)
> `/debug-stuck` Stop patching blindly. Isolate the failure with a minimal unit test, fix the root cause cleanly, and log the lesson in `docs/memory/WORKAROUNDS_AND_GOTCHAS.md`.

### Before Closing a Wave or Major Milestone
> `/verify-determinism` and `@ticket-audit-rubric.md`
