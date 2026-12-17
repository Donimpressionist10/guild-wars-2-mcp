# AGENTS.md

## Architecture Overview

`guild-wars-2-mcp` is a standalone Rust **Model Context Protocol (MCP)** server (Rust edition 2024, `rmcp` v3) backed exclusively by the official **Guild Wars 2 API v2** (`https://api.guildwars2.com/v2`) and a local SQLite cache. It does not scrape `wiki.guildwars2.com`.

### Workspace Layout

- `crates/gw2-core/` — Core GW2 client, caching, formatting, and error types:
  - `src/gw2.rs` — `Gw2Client`: `reqwest` + `ring`/`rustls` HTTP client, token-bucket rate limiter (capacity 150, refill 4.5 req/s to stay under ArenaNet's 300 req/min limit), `/v2/tokeninfo` scope checks, domain aggregation methods, and resumable item catalog sync (`sync_items`).
  - `src/cache.rs` — `CacheStore`: `sqlx` SQLite wrapper (`data/gw2_cache.db` by default) managing `kv_cache` (namespaced JSON + TTL, expired rows purged on startup) and `item_cache` (indexed on `LOWER(name)` for local name search).
  - `src/error.rs` — `CoreError` (`MissingApiKey`, `MissingPermission`, `ApiError`, `Http`, `Db`, `Json`, `NotFound`, `Other`).
  - `src/format.rs` — Helpers for copper-to-coin formatting (`Xg Ys Zc`), playtime, and UTF-8-safe truncation.
- `crates/guild-wars-2-mcp/` — MCP server binary & CLI:
  - `src/main.rs` — Parses CLI/env modes (`--stdio` / `MCP_TRANSPORT=stdio`, default Streamable HTTP via `axum` serving `/mcp` and `/health`, or `--sync-items[=all|tradable]`) and configures `tracing` to write **only to `stderr`**.
  - `src/server.rs` — `Gw2McpServer` (`rmcp` `#[tool_router]` + `ServerHandler`): defines `schemars` tool parameter structs, resolves per-request API keys (`x-gw2-api-key` HTTP header -> `GW2_API_KEY` fallback), and exposes all MCP tools (account-scoped and public).
- `skills/gw2-source-routing/` — Agent Skill teaching MCP hosts when to use this server vs. web search.
- `.agents/skills/tdd/` — Repo-local Agent Skill for the Red-Green-Refactor TDD workflow used when starting implementation.
- `.agents/skills/e2e-test/` — Repo-local Agent Skill and `scripts/mcp_e2e_client.py` harness for E2E testing the compiled binary.
- `.agents/skills/code-review/` — Repo-local Agent Skill for running a pre-PR security, correctness, and PII review via a read-only subagent (`Model: "pro"` / Gemini 4 Neon High).

### Request & Caching Flow

```text
MCP Client (stdio or Streamable HTTP /mcp)
  -> Gw2McpServer (schema deserialization, API key resolution, JSON / CallToolResult)
    -> Gw2Client (token scope check, cache lookup, rate-limited GW2 API v2 calls)
      -> CacheStore (SQLite: kv_cache + item_cache)
```

- **Authenticated cache**: Account responses are cached in `kv_cache` under the `account` namespace (`<sha256_fingerprint>:<path>`) for **150s**, and `/v2/tokeninfo` under the `tokeninfo` namespace (`<sha256_fingerprint>`) for **120s**. Account-aware tools expose optional `force_refresh: bool` to bypass it.
- **Public/static cache**: Stored in `kv_cache` with endpoint-appropriate TTLs (TP prices 180s, daily rotation 300s clamped to UTC midnight, Wizard's Vault season 6h, achievement catalogs 6h clamped to UTC midnight, bulk static catalogs/currencies/recipes 24h, per-ID achievement/skin/mini/title/trait/skill definitions 7d, negative hits 60s).
- **Item name resolution**: Numeric item IDs check `item_cache` first and fetch cache misses live from `/v2/items` (persisting them to `item_cache`); name-based lookups query local `item_cache` (populated opportunistically or via `--sync-items[=tradable|all]`).

### Development Conventions

- **Keep `stdout` clean**: All logging must go to `stderr` so `stdio` JSON-RPC and `--sync-items` JSON output stay uncorrupted.
- **Tool error handling**: Return domain/API/config errors as `CallToolResult::error(...)` via `CoreError` rather than panicking or failing the JSON-RPC transport.
- **Null-tolerant tool schemas**: Optional `bool` and `Vec` parameters on MCP tool arg structs should tolerate explicit JSON `null` values where appropriate (see `deserialize_null_*` helpers in `server.rs`).
- **Test-Driven Development (TDD)**: Follow `.agents/skills/tdd/SKILL.md` when starting implementation on any new feature, behavioral change, or bug fix (write a failing test first, verify Red, implement minimal code for Green, then refactor). Pure docs/skill edits and mechanical refactors covered by existing tests are exempt.
- **Testing & Verification**:
  - Unit tests use in-memory SQLite (`CacheStore::connect("sqlite::memory:")`) and `Gw2Client::with_mock_responder` (no network required): run `cargo test`.
  - Release build: `cargo build --release -p guild-wars-2-mcp`.
  - Live E2E checks: follow `.agents/skills/e2e-test/SKILL.md` to test the freshly compiled binary directly via `mcp_e2e_client.py`.

## Agent Workflow Rules

When making changes to this repository, all AI coding agents MUST follow this development, Git, and Pull Request workflow:

1. **Never commit or push directly to `main`.**
   - Always verify you are not on `main` before committing.
   - If you are on `main`, create a new branch from the latest `main` first.

2. **Use descriptive feature/fix branches.**
   - Name branches using a clear prefix:
     - `feat/<short-description>` for new features or enhancements
     - `fix/<short-description>` for bug fixes
     - `chore/<short-description>` for maintenance, docs, refactors, or tooling updates

3. **Start implementation with TDD.**
   - Before writing production code for any new feature, behavioral change, or bug fix, follow `.agents/skills/tdd/SKILL.md` to write and verify a failing test first, then implement the fix/feature and run `cargo test` + `cargo clippy --all-targets`.

4. **Run the pre-PR code review skill and address findings before opening a PR.**
   - Before running `gh pr create`, follow `.agents/skills/code-review/SKILL.md` to spin off a read-only review subagent (`Model: "pro"` / Gemini 4 Neon High) covering security, correctness, and public-repo PII/secrets.
   - Address all blocking/actionable findings and re-verify tests/lints before cutting the PR.

5. **Open a Pull Request for human review.**
   - Push your branch to `origin` (`git push -u origin <branch-name>`).
   - Open a Pull Request against `main` using `gh pr create` with a clear summary and verification steps.

6. **Never merge Pull Requests automatically.**
   - Do NOT run `gh pr merge` or merge branches into `main` yourself.
   - Leave PR review and merging to the repository owner.
