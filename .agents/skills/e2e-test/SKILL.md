---
name: e2e-test
description: >-
  Run end-to-end verification of guild-wars-2-mcp after code changes: builds the
  release binary, inspects the live MCP tool schemas from the freshly compiled
  binary, and exercises every changed or affected MCP tool (and HTTP/CLI modes
  when relevant). Use this skill whenever the user asks to run E2E tests, verify
  changes end-to-end, rebuild and test the binary, or test changed MCP tools.
---

# Guild Wars 2 MCP End-to-End Testing

This skill builds the `guild-wars-2-mcp` release binary and tests the **freshly compiled binary directly** over MCP JSON-RPC using [mcp_e2e_client.py](./scripts/mcp_e2e_client.py).

> **Why invoke the binary directly instead of the host's configured MCP tools?**
> An MCP host keeps the previously launched binary alive until reloaded, so calling the host's built-in `guild-wars-2` MCP tools after rebuilding may silently test an older binary. Spawning `target/release/guild-wars-2-mcp --stdio` directly guarantees you are testing the exact code just compiled.

## Procedure

### 1. Identify Changed Code and Affected Tools

Inspect the current working tree and branch diff against `main`:

```bash
git status -sb
git diff --stat
git diff main...HEAD --stat
```

Determine which tools and entry points were touched:

- **`crates/guild-wars-2-mcp/src/server.rs`**: Every added, removed, or modified `#[tool(...)]` handler or argument struct must be tested.
- **`crates/gw2-core/src/gw2.rs`**: Map each changed `Gw2Client` method to the tool(s) that call it (`get_account_summary`, `get_wallet`, `search_owned_items`, `list_characters`, `get_character_details`, `get_character_inventory`, `get_wizards_vault`, `get_daily_fractals`, `get_daily_weekly_progress`, `get_masteries`, `get_mastery_point_sources`, `get_legendary_armory`, `get_trading_post_activity`, `check_unlocks`, `list_achievement_categories`, `get_achievement_category`, `search_achievements`, `lookup_item`, `get_tp_prices`, `get_tp_listings`, `get_gem_exchange`, `get_crafting_recipes`, or `--sync-items`).
- **`crates/gw2-core/src/cache.rs` or `crates/gw2-core/src/format.rs`**: Test a representative public tool (`lookup_item`, `get_tp_prices`, `get_crafting_recipes`) plus at least one account tool if `GW2_API_KEY` is configured.
- **`crates/guild-wars-2-mcp/src/main.rs`**: Also run `http-smoke` (and test `--sync-items` validation if CLI parsing changed).
- If no files are modified and the user asked for a general E2E check, run a smoke suite covering the public tools (plus `get_account_summary` / `list_characters` if `GW2_API_KEY` is set).

### 2. Run Unit Tests and Build the Release Binary

Always run unit tests and rebuild the release binary before running E2E tool calls:

```bash
cargo test
cargo build --release -p guild-wars-2-mcp
```

Confirm the binary exists and was freshly built (`target/release/guild-wars-2-mcp`).

### 3. Verify MCP Handshake and Tool Schemas

Run `list-tools` against the newly built binary:

```bash
python3 .agents/skills/e2e-test/scripts/mcp_e2e_client.py list-tools --schemas
```

To inspect only the changed tools:

```bash
python3 .agents/skills/e2e-test/scripts/mcp_e2e_client.py list-tools --schemas --tools <tool_1> <tool_2>
```

Verify:
- Handshake succeeds cleanly with zero non-JSON output on `stdout` (logs must stay on `stderr`).
- Added tools appear, removed tools are absent, and changed tool `inputSchema` definitions (field names, types, `required` arrays, descriptions) match the intended changes.

### 4. Check API Key and Network Availability

- **Public tools** (`get_mastery_point_sources`, `list_achievement_categories`, `get_achievement_category`, `get_daily_fractals`, `lookup_item`, `get_tp_prices`, `get_tp_listings`, `get_gem_exchange`, `get_crafting_recipes`): Require outbound network access to `api.guildwars2.com/v2` (and `data/gw2_cache.db` for name-based queries), but **no** `GW2_API_KEY` (`get_mastery_point_sources`, `get_achievement_category`, and `get_daily_fractals` automatically enrich output with account progress when `GW2_API_KEY` is configured).
- **Account-scoped tools** (`get_account_summary`, `get_wallet`, `search_owned_items`, `list_characters`, `get_character_details`, `get_character_inventory`, `get_wizards_vault`, `get_daily_weekly_progress`, `get_masteries`, `get_legendary_armory`, `get_trading_post_activity`, `check_unlocks`, `search_achievements`): Require `GW2_API_KEY` in `.env` or the shell environment, plus outbound network access.

Check whether `GW2_API_KEY` is configured **without printing its value**:

```bash
python3 .agents/skills/e2e-test/scripts/mcp_e2e_client.py check-env
```

> **Never fake coverage:** If account-scoped tools changed and `GW2_API_KEY` is unavailable, still verify their `inputSchema` and graceful `MissingApiKey` error handling with `--expect-error`, and clearly report to the user that live account E2E calls were skipped until `GW2_API_KEY` is configured in `.env` or the environment.

### 5. Exercise Every Changed Tool End-to-End

Design test cases from the live `inputSchema` returned in Step 3. For **each changed tool**, test:
1. **Primary happy path** using realistic GW2 inputs (e.g., item IDs `19721` *Glob of Ectoplasm* and `19976` *Mystic Coin*; for character tools, call `list_characters` first to obtain a real character name).
2. **New or modified behavior / parameters** (e.g., batch arrays, optional filters omitted vs populated, boolean flags toggled).
3. **Edge or error path** (e.g., invalid category, nonexistent character/item, empty filter) using `--expect-error` (or `"expect_error": true` in batch mode) where a tool error is expected.

Run a single call:

```bash
python3 .agents/skills/e2e-test/scripts/mcp_e2e_client.py call \
  --tool lookup_item \
  --args '{"query": "19721"}'
```

Or run multiple cases in one MCP session with `batch` (use `--verbose` so you can inspect the actual JSON payloads):

```bash
python3 .agents/skills/e2e-test/scripts/mcp_e2e_client.py batch --verbose --cases '[
  {"name": "lookup by ID", "tool": "lookup_item", "args": {"query": "19721"}},
  {"name": "tp prices by IDs", "tool": "get_tp_prices", "args": {"item_ids": [19721, 19976]}},
  {"name": "crafting recipes by ID", "tool": "get_crafting_recipes", "args": {"item": "46742"}}
]'
```

> **Inspect the actual payload, not just the exit code.** Confirm the returned JSON has the expected keys, values, counts, formatting, and semantics for the change under test.

> **Cache isolation (optional):** If a test intentionally tests empty-cache behavior or cache mutations without touching `data/gw2_cache.db`, pass `--db 'sqlite:///tmp/gw2_e2e_test.db?mode=rwc'` (quoted so shells like `zsh` do not glob `?`) and remove the temp file afterward.

### 6. Verify HTTP Transport (When Entry Point or Transport Changed)

If `crates/guild-wars-2-mcp/src/main.rs`, HTTP middleware, or transport dependencies changed, run the Streamable HTTP smoke test (binds an ephemeral localhost port, verifies `GET /health` and `POST /mcp` initialize, then shuts down):

```bash
python3 .agents/skills/e2e-test/scripts/mcp_e2e_client.py http-smoke
```

### 7. Report Results

Provide a concise summary containing:
- **Build & unit tests**: `cargo test` and `cargo build --release -p guild-wars-2-mcp` status.
- **Changed tools tested**: Each tool, the exact test cases run (happy path + edge cases), and pass/fail status with key verified output details.
- **Skipped checks (if any)**: Explicitly note if any account-scoped live checks were skipped due to a missing `GW2_API_KEY` or network restriction.
- **Next step reminder**: If the user uses the compiled binary in an already-running MCP host, remind them to reload/restart the MCP server so the host picks up the freshly built `target/release/guild-wars-2-mcp`.
