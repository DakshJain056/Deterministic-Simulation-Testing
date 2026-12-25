---
name: log-decision
description: Appends a structured Architectural Decision Record (ADR) or Gotcha/Workaround entry into docs/memory/ so humans and future agents know why a decision was made.
---
# Skill: /log-decision

When asked to record a decision or workaround (or whenever pivoting mid-ticket):
1. Determine whether this is an **Architectural Decision** (`docs/memory/DECISIONS.md`) or a **Bug/Workaround/Gotcha** (`docs/memory/WORKAROUNDS_AND_GOTCHAS.md`)—or both.
2. Read the last entry number (`ADR-NNN` or `GOTCHA-NNN`) and increment by 1.
3. Append using the exact template already at the top of that file.
4. Keep reasoning concrete: include exact file paths, function names, and trade-offs so a fresh agent with zero prior chat context can immediately follow it.
