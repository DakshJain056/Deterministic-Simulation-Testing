# chaos-sim V2 Expansion Guide: Option 2 -> Option 3 -> Option 4 (`T14`–`T20`)

This expansion turns your completed Raft DST simulator (`T00`–`T13`) into a **3-in-1 real-world developer tool** without disrupting any existing tests:
1. **Option 2 (`T14`–`T15`):** Language-Agnostic Linearizability Verifier CLI + Automatic Counterexample Shrinker (`chaos-cli verify`).
2. **Option 3 (`T16`–`T17`):** Single-Binary Localhost TCP Chaos Proxy + Process Nemesis (`chaos-cli proxy-test`).
3. **Option 4 (`T18`–`T19`):** Browser-Playable WASM Chaos Lab deployed on GitHub Pages (`viewer/index.html`).
4. **Release Polish (`T20`):** GitHub Actions CI, automated Pages WASM build, and tool-positioned `README.md`.

---

## 1. Setup Command (Safe — Never Overwrites Existing Code or README)

```bash
unzip -n chaos-sim-v2-expansion.zip -d .
chmod +x scripts/*.sh
./scripts/install_v2_expansion.sh
git add -A
git commit -m "chore: add V2 tool expansion specs and tickets (T14-T20)"
git push -u origin main
```

---

## 2. Minimal-Intervention Batches for Helium & Hydrogen (4 Batches)

Run each batch in a **fresh Antigravity chat session**. Every ticket continues to follow `AGENTS.md`, `specs/contracts_v2.md`, `docs/memory/`, and auto-ships via `./scripts/ship_ticket.sh`.

| Batch | Option | Model | Antigravity Prompt (Copy-Paste) |
| :--- | :--- | :--- | :--- |
| **7** | **Opt 2** (`T14`→`T15`) | **Hydrogen** | `Read specs/contracts_v2.md and docs/memory/ first. Run /work-ticket sequentially for T14, then T15. Do not break any existing T00-T13 tests. Update docs/memory/ and ship EACH ticket via ./scripts/ship_ticket.sh.` |
| **8** | **Opt 3** (`T16`→`T17`) | **Hydrogen** | `Read specs/contracts_v2.md and docs/memory/ first. Run /work-ticket sequentially for T16, then T17. Guarantee RAII child-process cleanup on drop. Update docs/memory/ and ship EACH ticket via ./scripts/ship_ticket.sh.` |
| **9** | **Opt 4** (`T18`→`T19`) | **Hydrogen** *(T18)* / **Helium** *(T19)* | *Chat 9A (Hydrogen):* `Read specs/contracts_v2.md and docs/memory/ first. Run /work-ticket for T18 (crates/chaos-wasm), verify wasm32 compilation, and ship via ./scripts/ship_ticket.sh.`<br>*Chat 9B (Helium, after 9A pushes):* `Read specs/contracts_v2.md and docs/memory/ first. Run /work-ticket for T19 (upgrade viewer/index.html with dual-mode WASM Chaos Lab + Universal Inspector), and ship via ./scripts/ship_ticket.sh.` |
| **10** | **Release** (`T20`) | **Hydrogen** | `Run /work-ticket for T20. Add GitHub Actions CI and Pages WASM deploy workflows, upgrade README.md with tool positioning (preserving 100% of real T13 benchmark tables), run @ticket-audit-rubric.md, and ship via ./scripts/ship_ticket.sh.` |

---

## 3. One-Time GitHub Pages Toggle (After Batch 10 Pushes)
In your GitHub repo (`DakshJain056/Deterministic-Simulation-Testing`):
1. Go to **Settings → Pages → Build and deployment → Source** and choose **GitHub Actions**.
2. Once the `Deploy WASM Chaos Lab` workflow finishes, your live interactive tool goes live at:
   `https://dakshjain056.github.io/Deterministic-Simulation-Testing/`
