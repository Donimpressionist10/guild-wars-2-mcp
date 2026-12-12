# Backlog — Hardening & Data Blind Spots

Engineering backlog for running `guild-wars-2-mcp` as a standalone MCP server backing an AI agent, focusing on API fairness, reliability, performance, and closing GW2 data gaps.

---

## 0. Bugs (High Priority)

### 0.1 `wiki.guildwars2.com` Returns `HTTP 403 Forbidden` (AWS WAF)
- **Area:** `crates/gw2-core/src/wiki.rs`, `crates/gw2-core/src/gw2.rs`
- **Diagnosis (confirmed):** Two separate AWS WAF (`awselb/2.0`) triggers were observed:
  1. VPN IP ranges are blocked across `wiki.guildwars2.com` (including browsers).
  2. Even with VPN disabled, ArenaNet's WAF returns `HTTP/2 403` to `WikiClient`'s User-Agent (`GW2AICompanionMCP/0.1 (personal local Guild Wars 2 assistant)`), while a standard non-AI User-Agent (`TyriaCompanion/0.1 ...`) returns `200`—indicating an anti-AI-scraper User-Agent rule on the wiki WAF.
- **Impact:** Breaks `search_wiki`, `get_wiki_page`, and Semantic MediaWiki name-to-ID resolution (`find_item_ids_by_name`), which in turn causes `lookup_item`, `get_tp_prices(item_names=...)`, and `get_crafting_recipes` by name to fail for any item not already in `item_cache`.
- **Tasks:**
  - Decouple `lookup_item`, `get_tp_prices(item_names=...)`, and `get_crafting_recipes` from `wiki.guildwars2.com` by supporting a polite, incremental local item-catalog sync from the official `api.guildwars2.com/v2/items` into SQLite `item_cache` (e.g., `guild-wars-2-mcp --sync-items`, respecting the rate limiter).
  - Improve `WikiClient` error messaging on `403` so the agent knows ArenaNet's WAF blocked direct wiki access (and can fall back to web search or cached data).
  - Respect GW2 Wiki's API/bot policy (if direct wiki API access is desired, check wiki guidelines / `Special:BotPasswords` rather than disguising automated AI traffic).

---

## 1. Hardening & Reliability

### 1.1 Enable SQLite WAL Mode & Busy Timeout
- **Area:** `crates/gw2-core/src/cache.rs`
- **Problem:** When running `guild-wars-2-mcp` over `stdio`, multiple agent sessions can spawn separate processes sharing `gw2_cache.db`. Without WAL mode and a busy timeout, concurrent cache writes can fail with `SQLITE_BUSY`.
- **Tasks:**
  - Configure `SqliteConnectOptions` with `.journal_mode(SqliteJournalMode::Wal)` and `.busy_timeout(Duration::from_secs(5))`.
  - Optionally enable `synchronous = NORMAL` for faster local cache writes.

### 1.2 Add `429` / `503` Retry with Backoff to `Gw2Client`
- **Area:** `crates/gw2-core/src/gw2.rs` (`Gw2Client::get_json`)
- **Problem:** Transient HTTP `429 Too Many Requests` and `503 Service Unavailable` responses immediately fail the tool call instead of retrying cleanly.
- **Tasks:**
  - Respect `Retry-After` headers when present; otherwise apply capped exponential backoff with jitter (e.g., up to 3 attempts).
  - Surface clear error context if retries are exhausted.

### 1.3 Fix Concurrent Waiter Race in `RateLimiter`
- **Area:** `crates/gw2-core/src/gw2.rs` (`RateLimiter`, `acquire_rate_limit`)
- **Problem:** `acquire_rate_limit` computes a sleep duration, drops the mutex, and sleeps. Under parallel tool calls (e.g., `tokio::join!`), multiple tasks arriving when the bucket is empty can wake up simultaneously and burst together.
- **Tasks:**
  - Reserve token debt / next-available-slot timestamps inside the mutex (GCRA or reservation-based token bucket) so concurrent callers space out cleanly.

### 1.4 Add Rate Limiting & `maxlag` to `WikiClient`
- **Area:** `crates/gw2-core/src/wiki.rs`
- **Problem:** `WikiClient` currently has no rate limiter and does not pass MediaWiki's `maxlag` parameter. Semantic MediaWiki `action=ask` queries (`find_item_ids_by_name`) are relatively expensive for the wiki servers, especially when `get_tp_prices` resolves multiple uncached item names sequentially.
- **Tasks:**
  - Add a gentle rate limiter (e.g., 1–2 req/s with a small burst) to `WikiClient`.
  - Pass `maxlag=5` on API requests and handle `maxlag` / `429` / `503` responses with backoff.
  - Batch or deduplicate item name resolutions in `get_tp_prices` before hitting SMW.

### 1.5 Add Short-TTL Local Caching for Authenticated Account Endpoints
- **Area:** `crates/gw2-core/src/gw2.rs`
- **Problem:** Account endpoints (`/account/bank`, `/account/materials`, `/account/inventory`, `/characters?ids=all`, `/account/wallet`, `/account/achievements`, `/account/wizardsvault/*`, `/commerce/transactions/*`) are not cached locally. Multi-turn Q&A in a single session repeatedly hits ArenaNet even though ArenaNet itself caches authenticated endpoints for ~5 minutes server-side.
- **Tasks:**
  - Cache authenticated account responses in SQLite `kv_cache` keyed by `short_key_fingerprint(api_key)` + endpoint with a short TTL (e.g., 120–180 seconds).
  - Add an optional `force_refresh: bool` parameter on account tools (or a dedicated `clear_account_cache` tool) when the user wants to bypass the local cache.

### 1.6 Improve Cold-Cache Achievement Search
- **Area:** `crates/gw2-core/src/gw2.rs` (`search_achievements`)
- **Problem:** `search_achievements` caps uncached definition fetches at 600 IDs per call. On a fresh cache for a veteran account with thousands of achievements, name-based queries can miss valid matches until the cache warms up across multiple calls.
- **Tasks:**
  - Support resolving achievement names via GW2 Wiki SMW (`Has game id` / achievement queries) as a fallback to pinpoint IDs directly before fetching `/v2/achievements?ids=...`.
  - Optionally add a background or explicit cache-warm utility for static definitions (items, achievements, skins).

---

## 2. Data & Tool Blind Spots

### 2.1 Preserve Wiki Tables & Infoboxes
- **Area:** `crates/gw2-core/src/wiki.rs` (`WikiClient::get_page`)
- **Problem:** `prop=extracts&explaintext=1` strips MediaWiki tables and infoboxes. In GW2, vendor costs, Mystic Forge recipes, event timers, mastery point sources, and drop tables frequently live inside tables/infoboxes.
- **Tasks:**
  - Add a mode or fallback using `action=parse` (HTML → compact Markdown conversion preserving tables and infobox key/value pairs) or `prop=revisions` wikitext parsing for structured sections.
  - Keep output bounded (`max_chars`) and clean for LLM consumption.

### 2.2 Character Builds, Traits, Skills & Equipment Tabs
- **Area:** `crates/gw2-core/src/gw2.rs`, `crates/guild-wars-2-mcp/src/server.rs`
- **Problem:** `get_character_details` currently returns equipped gear and crafting levels, but not specializations, traits, utility/elite skills, relics, or multiple build/equipment tabs.
- **Tasks:**
  - Query `/v2/characters/:id/buildtabs?tabs=all` and `/v2/characters/:id/equipmenttabs?tabs=all` (when `builds` permission is present).
  - Resolve trait, specialization, and skill IDs via cached `/v2/specializations`, `/v2/traits`, and `/v2/skills`.
  - Expose in `get_character_details` (or a dedicated `get_character_build` tool).

### 2.3 Skin Unlock Lookups by Name
- **Area:** `crates/gw2-core/src/gw2.rs` (`check_unlocks`)
- **Problem:** `check_unlocks(category="skins", query=...)` only returns the total unlocked skin count and does not support searching by skin name.
- **Tasks:**
  - Support querying specific skins by resolving skin names via local SQLite cache + GW2 Wiki SMW (or `/v2/skins?ids=...`) and checking membership against `/v2/account/skins`.

### 2.4 Legendary Armory Tool
- **Area:** `crates/gw2-core/src/gw2.rs`, `crates/guild-wars-2-mcp/src/server.rs`
- **Problem:** Legendary gear stored in the Armory does not appear in bank/bags, so `search_owned_items` and gear planning miss owned legendaries.
- **Tasks:**
  - Add `/v2/account/legendaryarmory` support, resolving item IDs and owned counts via `item_cache`.

### 2.5 Account Progression Gaps (Masteries, Raids, Strikes, Dungeons, Home/Homestead)
- **Area:** `crates/gw2-core/src/gw2.rs`, `crates/guild-wars-2-mcp/src/server.rs`
- **Problem:** Common weekly/progression questions ("what raids have I cleared this week?", "what masteries am I missing?") cannot currently be answered via MCP.
- **Tasks:**
  - Add tools or extend progression summaries for:
    - `/v2/account/raids` (weekly boss clears)
    - `/v2/account/masteries` & `/v2/account/mastery/points`
    - `/v2/account/dungeons` (daily paths)
    - `/v2/account/home/nodes` & `/v2/account/homestead/glyphs`

### 2.6 Achievement Bit-Level Details
- **Area:** `crates/gw2-core/src/gw2.rs` (`format_achievement_status`)
- **Problem:** `search_achievements` currently returns `completed_bits_count` and `total_bits_count`, but omits which specific bits are done vs. remaining (and their text/item descriptions from `def.bits`).
- **Tasks:**
  - Return the list of remaining (and optionally completed) bit entries with resolved item/skin names when `def.bits` references item or skin IDs.
  - Makes collection tracking ("which Skyscale eggs/items am I still missing?") work directly from the API without guessing.

---

## 3. Standalone MCP Operations

### 3.1 Antigravity `mcp_config.json` & Plugin Packaging
- **Tasks:**
  - Document and provide a ready-to-use release build + `mcp_config.json` snippet for Antigravity (both `stdio` and Streamable HTTP modes).
  - Optionally bundle `mcp_config.json`, GW2 rules, and GW2 skills (see `FEATURES.md`) into a local Antigravity plugin for single-toggle management.
