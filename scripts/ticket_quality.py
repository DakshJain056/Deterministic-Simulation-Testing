"""Backend reuse preflight and staged ticket review. Run from the repository root."""
import argparse
import json
from pathlib import Path
import re
import subprocess


def git(*args):
    return subprocess.check_output(["git", *args], text=True)


def require(ok, reason):
    if not ok:
        raise SystemExit("Quality gate stopped: " + reason)


def board(text):
    rows = {}
    for line in text.splitlines():
        if re.match(r"^\| [QT]\d\d \|", line):
            ticket, state, _, _, _, deps, _ = map(str.strip, line.strip("|").split("|"))
            require(ticket not in rows, "duplicate row " + ticket)
            rows[ticket] = state, re.findall(r"[QT]\d\d", deps)
    return rows


def duplicate_hints(hits):
    """Compare runs of eight substantive lines in matching Rust files at baseline."""
    files = sorted({hit.split(":", 2)[1] for hit in hits if ".rs:" in hit})
    seen, reported = {}, set()
    for path in files:
        lines = [(i, text.strip()) for i, text in enumerate(git("show", "HEAD:" + path).splitlines(), 1)
                 if len(text.strip()) >= 5 and not text.lstrip().startswith("//")]
        for i in range(len(lines) - 7):
            block = tuple(text for _, text in lines[i:i + 8])
            prior, start = seen.setdefault(block, (path, lines[i][0]))
            if (prior, start) == (path, lines[i][0]) or (prior, path) in reported:
                continue
            print(f"Compare {prior}:{start} with {path}:{lines[i][0]} (8 matching lines)")
            reported.add((prior, path))
            if len(reported) == 6:
                return


def preflight(ticket, pattern, receipt):
    rows = board(Path("specs/STATUS.md").read_text())
    require([k for k, (s, _) in rows.items() if s in ("ACTIVE", "BLOCKED")] == [ticket]
            and rows[ticket][0] == "ACTIVE", "expected one ACTIVE ticket")
    deps = rows[ticket][1]
    require(all(rows.get(d, ("",))[0] == "DONE" for d in deps), "unfinished prerequisite")
    card = Path(f"specs/tickets/{ticket}.md").read_text()
    require(re.findall(r"[QT]\d\d", card.split("Requires ")[1].split(" ·")[0]) == deps,
            "card and board dependencies differ")
    require(not git("diff", "--cached", "--name-only"), "index must be clean")
    if ticket != "Q00":
        scope = re.findall(r"`([^`]+)`", card.split("**Scope** — ")[1].splitlines()[0])
        require(scope and not git("status", "--porcelain", "--", *scope),
                "implementation paths already changed. Resume from the original receipt or reconcile edits")
    require(pattern and len(pattern.strip()) >= 3, "supply a focused symbol or behavior pattern")
    result = subprocess.run(["git", "grep", "-nE", "-e", pattern, "HEAD", "--",
                             "crates", "scripts", "specs/contracts*", ".agents"],
                            stdout=subprocess.PIPE, text=True)
    require(result.returncode in (0, 1), "search failed")
    hits = result.stdout.splitlines()
    print(f"{len(hits)} matches. Inspect callers, tests and alternate names before editing.")
    for hit in hits[:16]:
        print(hit[:180])
    duplicate_hints(hits)
    receipt.parent.mkdir(parents=True, exist_ok=True)
    receipt.write_text(json.dumps({"base": git("rev-parse", "HEAD").strip(), "query": pattern,
                                   "hits": len(hits)}))


def test_boundary(ref, path):
    if "/tests/" in "/" + path:
        return 0
    exists = git("ls-tree", "--name-only", ref, "--", path) if ref else git("ls-files", "--", path)
    if not exists:
        return float("inf")
    content = git("show", ref + ":" + path)
    # Inline Rust tests conventionally occupy the tail. Review mixed files manually.
    boundary = re.search(r"(?m)^#\[cfg\(test\)\]\s*mod tests\s*\{", content)
    return content.count("\n", 0, boundary.start()) + 1 if boundary else float("inf")


def review(ticket, receipt, enforce):
    require(receipt.exists(), "missing reuse preflight")
    evidence = json.loads(receipt.read_text())
    require(evidence["base"] == git("rev-parse", "HEAD").strip(), "preflight base changed")
    print("Preflight:", evidence)
    counts = [0, 0, 0, 0]
    changed = git("diff", "--cached", "--no-renames", "--name-only", "-z").split("\0")
    source = [p for p in changed if p.endswith((".rs", ".py", ".sh", ".mjs", ".js", ".yml", ".yaml"))]
    for path in source:
        sides = [test_boundary(ref, path) for ref in ("HEAD", "")]
        in_hunk = False
        for line in git("diff", "--cached", "--no-renames", "-U0", "--", path).splitlines():
            if line.startswith("@@ "):
                in_hunk = True
                old, new = map(int, re.match(r"@@ -(\d+)(?:,\d+)? \+(\d+)", line).groups())
            elif in_hunk and line.startswith("+"):
                counts[2 if new >= sides[1] else 0] += 1
                new += 1
            elif in_hunk and line.startswith("-"):
                counts[3 if old >= sides[0] else 1] += 1
                old += 1
    added, removed, tests, deleted = counts
    print(f"Estimated production +{added}/-{removed}, tests +{tests}/-{deleted}")
    required = ["Reuse", "Diff", "Duplication", "Safety"]
    if added > 300:
        required.append("Size rationale")
    if added > 1000:
        required.append("Decomposition")
    sensitive = ticket == "Q02" or (
        (added or removed) and any(p.startswith(("crates/raft-core/src/", "crates/oracle/src/"))
                                   for p in source)
    )
    if added > 500 or sensitive:
        required.append("Independent review")
    print("Required handover fields:", ", ".join(required))
    if not enforce:
        return
    status = board(git("show", ":specs/STATUS.md"))
    require(ticket in status and status[ticket][0] == "DONE", "missing DONE row")
    require(all(status.get(d, ("",))[0] == "DONE" for d in status[ticket][1]), "missing dependency")
    handover = git("show", ":docs/memory/HANDOVER.md").split("## Handover — ")[-1]
    require(re.match(ticket + r"([ :\n]|$)", handover), "latest handover must be for " + ticket)
    for field in required:
        require(re.search(r"(?m)^- " + field + r": [^\n]{12,}$", handover), "missing detail for " + field)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["preflight", "report", "check"])
    parser.add_argument("ticket")
    parser.add_argument("pattern", nargs="?")
    args = parser.parse_args()
    require(re.fullmatch(r"T(?:2[1-9]|[3-5]\d|6[0-8])|Q0[0-7]", args.ticket), "invalid ticket ID")
    receipt = Path(git("rev-parse", "--git-path", f"ticket-evidence/{args.ticket}/reuse.json").strip())
    if args.mode == "preflight":
        preflight(args.ticket, args.pattern, receipt)
    else:
        review(args.ticket, receipt, args.mode == "check")
