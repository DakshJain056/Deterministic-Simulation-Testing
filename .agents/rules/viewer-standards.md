---
trigger: glob
globs: "viewer/**/*"
description: "Zero-build HTML5 Canvas Lamport trace visualizer standards."
---
# Lamport Space-Time Viewer Standards
- `viewer/index.html` MUST be 100% self-contained (zero npm/bundler build step) so it deploys directly to GitHub Pages.
- Follow the exact `TraceFile` / `TraceEvent` JSON schema in `specs/contracts.md`.
- Visual style: warm, crisp, high-contrast engineering aesthetic (clean light paper/parchment or warm slate palette—avoid generic neon-purple AI templates).
- Required interactive controls:
  - File picker + sample dropdown (`viewer/samples/figure8.json`, `viewer/samples/stale_leader_read.json`).
  - Smooth horizontal pan & zoom along virtual time axis.
  - Horizontal lifelines for Nodes `0..N-1` and Clients.
  - Color-coded RPC arrows (solid for delivered, dashed crimson with `X` for dropped/partitioned).
  - Shaded red/gray bands for active partitions and crashed intervals.
  - Crimson violation banner with a "Jump to Violation" button.
  - Click any node/event to inspect `term`, `role`, `commit_index`, `last_applied`, `log`, and `kv_state`.
