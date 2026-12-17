---
name: tdd
description: >-
  Run a test-driven development (Red-Green-Refactor) workflow tailored to
  guild-wars-2-mcp. Use when starting implementation on any new feature,
  behavioral change, or bug fix before writing production code.
---

# Guild Wars 2 MCP Test-Driven Development (TDD)

Follow a strict **Red -> Green -> Refactor** loop using fast, offline unit tests before touching production code.

## Scope & Exemptions

- **Use TDD for:**
  - Bug fixes (write a failing regression test reproducing the bug before fixing it).
  - New MCP tools, tool arguments, or schema changes.
  - New or modified `Gw2Client` methods, API v2 response parsing, or aggregation logic.
  - Caching (`CacheStore` TTLs, namespaces, key isolation), formatting helpers, or CLI/transport parsing.
- **Exempt:**
  - Pure documentation, `SKILL.md`, comment, or config-only changes.
  - Pure mechanical refactors that preserve behavior already covered by existing tests (run `cargo test` before and after).

## Procedure

### 1. Pick the Right Test Layer

Write the failing test in the lowest layer that owns the behavior:

- **GW2 client & API parsing (`crates/gw2-core/src/gw2.rs` -> `mod tests`)**:
  - Use `CacheStore::connect("sqlite::memory:")` and `Gw2Client::with_mock_responder(cache, |path| ...)`.
  - Note: `path` passed to the mock responder omits the `/v2` prefix (for example `"/tokeninfo"`, `"/account/wallet"`, `"/characters?ids=all"`).
  - Model realistic GW2 API v2 payloads, including optional/missing/`null` fields, array `null` slots (e.g., empty bank/bag slots), permission checks, UTC-midnight TTL clamping, and cache hit/miss request counts.
- **SQLite cache (`crates/gw2-core/src/cache.rs` -> `mod tests`)**:
  - Use `CacheStore::connect("sqlite::memory:")` to verify `kv_cache` TTL expiration/purging, namespace isolation, and `item_cache` lookup/upsert behavior.
- **Formatting helpers (`crates/gw2-core/src/format.rs` -> `mod tests`)**:
  - Pure unit tests for coin formatting, playtime, and UTF-8-safe truncation.
- **MCP server & schemas (`crates/guild-wars-2-mcp/src/server.rs` -> `mod tests`)**:
  - Verify `server.tool_router.list_all()`, `schemars` `input_schema` properties/required fields, `force_refresh` exposure, and `serde_json::from_str` arg deserialization (including explicit JSON `null` values for `deserialize_null_*` fields).
- **CLI & transport config (`crates/guild-wars-2-mcp/src/main.rs` -> `mod tests`)**:
  - Unit tests for CLI flags and environment variable parsing.

### 2. Red — Write and Verify the Failing Test

1. Add the new unit test(s) describing the desired behavior or reproducing the bug.
2. Run only the targeted test(s) for a fast inner loop:

   ```bash
   cargo test -p gw2-core <test_name>
   # or
   cargo test -p guild-wars-2-mcp <test_name>
   ```

3. **Confirm it fails for the right reason:**
   - For a bug fix or behavior change, confirm the test compiles and fails on the assertion demonstrating the bug/missing behavior.
   - For a brand-new method, type, or struct field, add only the minimal signature/`todo!()` stub (or field) needed for the test to compile, then run `cargo test` to confirm the expected runtime failure before implementing the logic.
   - Never weaken test assertions to match broken behavior.

### 3. Green — Write Minimal Production Code

1. Implement the smallest change needed to satisfy the failing test(s) while honoring [AGENTS.md](../../../AGENTS.md) conventions:
   - Keep `stdout` clean (`tracing` goes to `stderr` only).
   - Surface domain/API/config errors via `CoreError` -> `CallToolResult::error(...)` rather than panicking.
   - Keep optional MCP `bool` and `Vec` args null-tolerant where appropriate.
   - Preserve per-API-key cache isolation (`account` / `tokeninfo` fingerprints).
2. Re-run the targeted test(s) and confirm they pass.

### 4. Refactor & Verify

1. Clean up duplication, extract helpers if needed, and ensure edge-case guards remain intact without changing tested behavior.
2. Run the full test suite and linter:

   ```bash
   cargo test
   cargo clippy --all-targets
   ```

3. After TDD passes, continue with the repo verification pipeline:
   - Run [e2e-test](../e2e-test/SKILL.md) if MCP tools, schemas, `Gw2Client` endpoints, caching, or transport changed.
   - Run [code-review](../code-review/SKILL.md) before opening a Pull Request.
