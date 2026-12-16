---
name: code-review
description: >-
  Run a pre-PR security, correctness, and public-repo privacy/PII code review
  of the current branch against origin/main using a read-only subagent on the
  flagship reasoning model (Gemini 4 Neon High / `Model: "pro"`). Use before
  opening any Pull Request so blocking findings are fixed before cutting the PR.
---

# Pre-PR Code Review

Run an independent, read-only subagent review of your branch before opening a Pull Request against `main`.

## Procedure

### 1. Export the Full Diff to Scratch
Ensure `origin/main` is up to date (`git fetch origin main`), then write the working-tree status, full commit metadata, and unified diff to your conversation scratch directory (`<scratch>/pre-pr-review.diff`) so a read-only subagent can inspect every changed line (including staged/unstaged changes):

```bash
mkdir -p "<scratch>"
{
  echo "=== STATUS ==="
  git status -sb -uall
  echo "=== COMMITS ==="
  git log origin/main..HEAD --format=fuller --stat
  echo "=== DIFF VS origin/main ==="
  git diff origin/main
} > "<scratch>/pre-pr-review.diff"
```

If there are new untracked files that will be committed, list their paths in the subagent prompt (or stage them first with `git add -N` so they appear in `git diff origin/main`).

### 2. Invoke the Read-Only Review Subagent
Call `invoke_subagent` with:
- **`TypeName`**: `"research"` (read-only sandbox, no edits)
- **`Role`**: `"Security & Code Reviewer"`
- **`Model`**: `"pro"` *(Gemini 4 Neon High / flagship reasoning tier — never `flash` or `flash_lite`)*
- **`Prompt`**: Use the template below, substituting `<scratch>/pre-pr-review.diff` and the repository path.

```text
Perform a critical pre-PR code review of the branch changes in <repo-path> before opening a Pull Request to a PUBLIC repository.

Read the full status, commit log, and unified diff at:
<scratch>/pre-pr-review.diff

Inspect surrounding repository files as needed for context (especially cache helpers, HTTP auth/isolation, tool schemas, tests, and docs).

Review across three dimensions:
1. Security (including Streamable HTTP multi-user mode & untrusted MCP args):
   - Cross-user / API-key cache isolation, shared static cache poisoning, `force_refresh` abuse.
   - SQL, URL/path injection, or SSRF.
   - Rate-limit amplification, unbounded inputs, or oversized MCP payloads.
   - Secret/internal-path disclosure in errors or logs; panics or integer overflows.
2. Correctness & Edge Cases:
   - Real GW2 API v2 schemas & semantics (missing/null fields, caps, rollover TTLs, cache schema compatibility).
   - Error handling vs. graceful degradation, ambiguity/disambiguation, null-tolerant MCP schemas.
   - Realistic unit tests (matching real API shapes) and doc/skill alignment.
3. Public-Repo Privacy / PII / Secrets:
   - Check every changed line, untracked file, and commit metadata for API keys, tokens, secrets, personal emails, local filesystem paths (`/Users/...`, `/home/...`, `.gemini`), personal GW2 account names (`Name.1234`), or personal character names.

Return:
- Verdict: Ready for PR / Minor fixes recommended / Blocking issues found
- Findings grouped by severity (Critical / High / Medium / Low / Info) with file path, line numbers, root cause, and concrete fix
- Explicit Privacy / PII / Secrets PASS/FAIL summary
```

### 3. Address Findings Before Cutting the PR
1. **Fix all blocking findings** (all Critical, High, and Medium issues, plus any clear Low correctness/polish issues) before running `gh pr create`.
2. **Re-verify** after fixes:
   - `cargo test`
   - `cargo clippy --all-targets`
   - Release build + `.agents/skills/e2e-test/SKILL.md` checks if Rust code or tool schemas changed.
3. **Re-run review if fixes were substantial** so the final branch state is verified clean.
4. Only after the review passes cleanly, push the branch and open the PR with `gh pr create`.
