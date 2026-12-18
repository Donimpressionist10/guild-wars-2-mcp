# guild-wars-2-mcp

An unofficial, standalone Rust **Model Context Protocol (MCP)** server for **Guild Wars 2**, built with the official [`rmcp`](https://crates.io/crates/rmcp) SDK.

It connects AI assistants and MCP-compatible hosts (such as Claude Desktop, IDEs, and custom agents) exclusively to the official **Guild Wars 2 API v2** (`api.guildwars2.com/v2`) — live account data, item definitions, Trading Post prices, and crafting recipes — backed by a lightweight local SQLite cache.

> **Official GW2 API v2 only:** `guild-wars-2-mcp` does not scrape `wiki.guildwars2.com`. For GW2 Wiki guides, container contents, vendor costs, NPCs, or Mystic Forge recipes, use your host agent's built-in web search alongside this server.

## Features

- **Dual MCP Transports**:
  - **`stdio`** (`--stdio` or `MCP_TRANSPORT=stdio`) for desktop MCP clients and local editors.
  - **Streamable HTTP** (default, listening on `http://127.0.0.1:8080/mcp` with a `/health` endpoint) for remote/local HTTP MCP clients and multi-user setups.
- **22 Official GW2 API v2 MCP Tools**:
  - **Account & Progression** *(requires GW2 API key; all tools cache authenticated responses locally for 150s and accept an optional `force_refresh: true` parameter to bypass the cache)*:
    - `get_account_summary` — account overview, expansions, fractal level, WvW rank, playtime, and API key permissions.
    - `get_wallet` — wallet currencies (gold, karma, laurels, astral acclaim, spirit shards, map currencies) with optional multi-filter matching (`filters`).
    - `search_owned_items` — batch-search bank, material storage, shared inventory, and character bags for one or more item names or IDs (`queries`) in a single call, with an optional `locations` filter (`bank`, `materials`, `shared`, `characters`, `character:<name>`).
    - `list_characters` — list characters with profession, race, level, playtime, and crafting disciplines.
    - `get_character_details` — equipped gear (with item types/subtypes, upgrades, infusions, selected stats), crafting levels, and optional equipment templates (`equipment_tabs`, requires `builds` or `inventories` scope) and build templates (`build_tabs`, requires `builds` scope) with resolved specializations, traits, and skills (`include_tabs`).
    - `get_character_inventory` — inspect all bags and items carried by a character with bag types, item flags/binding/descriptions, material storage deposit status, vendor values, and live Trading Post prices.
    - `get_wizards_vault` — current Wizard's Vault season info, daily/weekly/special objectives and Astral Acclaim rewards, plus optional reward shop listings (`include_listings`, `listing_type`, `only_available`) with remaining purchase limits.
    - `get_daily_weekly_progress` — daily and weekly reset lockouts (completed vs remaining) across World Bosses, Hero's Choice Map Chests, Daily Time-Gated Crafting, Dungeon Paths, and Weekly Raid Encounters (`categories` filter optional).
    - `get_masteries` — unlocked Mastery tracks, unlocked/locked tiers, and Mastery Point balances per region (optionally filtered by `region` or `query`).
    - `get_legendary_armory` — unlocked Legendary Armory items with copy counts, max armory limits, and resolved item types/subtypes/weight classes (optionally filtered by `category` or `query`).
    - `get_trading_post_activity` — active buy orders, sell listings, delivery box gold/items, and opt-in 90-day completed buy/sell transaction history (`include_history`, `history_limit`, `history_page`).
    - `check_unlocks` — check account unlocks (`mounts`, `dyes`, `minis`, `gliders`, `titles`, `outfits`, `novelties`, `skins`; for `novelties`, returns `slot` and `unlock_item_ids` and matches name or exact slot; for `skins`, supports comma-separated numeric skin IDs or name substrings resolved via local `item_cache`).
    - `search_achievements` — batch-search account achievement progress for one or more names or IDs (`queries`) in a single call, with tiers, AP earned/remaining, repeatable counts/caps, prerequisites, rewards, and resolved collection bits (`include_bits`).
  - **Public Game Data** *(no API key required; tools that optionally enrich with account progress also accept `force_refresh: true`)*:
    - `get_mastery_point_sources` — list all achievements across every category that award a Mastery Point in a region or expansion (`region`, e.g. `"Desert"` / `"Path of Fire"`, `"Maguuma"` / `"Heart of Thorns"`, `"Tyria"`, `"Jade"`, `"Sky"`, `"Wild"`, `"Magic"`), sorted with uncollected open-world Mastery Insights and nearly-completed achievements first (`only_incomplete`, `source_type`, `query`, `include_bits`); automatically annotates earned status, prerequisites, progress percentages, and region Mastery Point balances when an API key with `progression` scope is configured.
    - `list_achievement_categories` — browse or search GW2 achievement groups and categories (`/v2/achievements/groups` and `/v2/achievements/categories`), optionally filtered by `group` or `query` (e.g. Festivals, Wintersday, Collections, Daily).
    - `get_achievement_category` — get all achievements and collections in a category (by numeric ID or category name, including 0-progress achievements), with tiers, AP earned/remaining, repeatable caps, prerequisites, rewards, and resolved collection bits (`only_incomplete`, `only_mastery_points`, `include_bits`); automatically annotates account progress and category AP summaries when an API key with `progression` scope is configured.
    - `get_daily_fractals` — today's active Daily and Daily Recommended Fractals (`/v2/achievements/categories/88`); automatically annotates account completion status and fractal level when an API key with `progression` scope is configured.
    - `lookup_item` — look up item definitions by numeric item ID (live `/v2/items`) or name substring (local SQLite `item_cache`).
    - `get_tp_prices` — live Trading Post buy/sell prices by item IDs or cached item names.
    - `get_tp_listings` — live Trading Post order-book depth (buy/sell price ladders with quantities, listing counts, and cumulative depth) for up to 25 item IDs or cached item names (`depth`, default 10, max 50).
    - `get_gem_exchange` — live Gem/Gold exchange rates (`/v2/commerce/exchange/coins` and `/v2/commerce/exchange/gems`) with formatted coin output and 100/400/800 gem benchmarks.
    - `get_crafting_recipes` — crafting recipes for an output item (by numeric ID or cached item name) with resolved ingredients and live Trading Post cost estimates.
- **SQLite Caching & Incremental Item Catalog Sync**: Caches GW2 static definitions, items, Trading Post prices, and short-TTL (150s; `/tokeninfo` 120s) authenticated account snapshots locally in `data/gw2_cache.db` (persisted unencrypted on local disk, keyed by SHA-256 API key fingerprint, with expired rows purged on startup). Includes a polite, rate-limited CLI command (`--sync-items=tradable` / `--sync-items`) to pre-populate `item_cache` for fast name-based lookups.
- **Per-Request Key Isolation (HTTP)**: In Streamable HTTP mode, clients can pass a user's key per request via the `x-gw2-api-key` HTTP header (falling back to `GW2_API_KEY` if configured).

## Workspace Layout

- `crates/gw2-core` — GW2 API v2 client, formatting helpers, and SQLite cache layer.
- `crates/guild-wars-2-mcp` — standalone MCP server binary exposing all tools over `stdio` and Streamable HTTP, plus the `--sync-items` catalog sync CLI.
- `skills/` — domain-specific Agent Skills for MCP host agents (see [Agent Skills](#agent-skills)).

## Prerequisites

- [Rust toolchain](https://rustup.rs/) (edition 2024)
- A Guild Wars 2 API key from [account.arena.net/applications](https://account.arena.net/applications) (required only for account-scoped tools; grant the scopes you want to query, such as `account`, `inventories`, `characters`, `builds`, `wallet`, `tradingpost`, `unlocks`, `progression`).

## Building

```bash
cargo build --release -p guild-wars-2-mcp
```

The compiled binary will be located at `target/release/guild-wars-2-mcp`.

## Configuration

Copy `.env.example` to `.env` if you want to load configuration from a local file:

```bash
cp .env.example .env
```

| Environment Variable | Default | Description |
| --- | --- | --- |
| `GW2_API_KEY` | *(unset)* | GW2 API key used in `stdio` mode, or as a fallback in HTTP mode when `x-gw2-api-key` is not provided. |
| `MCP_TRANSPORT` | *(unset / HTTP)* | Set to `stdio` to use `stdio` transport (equivalent to passing `--stdio`). |
| `MCP_BIND_ADDR` | `127.0.0.1:8080` | Bind address for Streamable HTTP mode. |
| `CACHE_DATABASE_URL` | `sqlite://data/gw2_cache.db?mode=rwc` | SQLite connection string for the local cache database. |
| `RUST_LOG` | `guild_wars_2_mcp=info,gw2_core=info` | Tracing log filter (always written to `stderr`). |

## Syncing the Local Item Catalog (Optional, Recommended)

Because the GW2 API v2 does not offer a server-side item name search endpoint, name-based calls to `lookup_item`, `get_tp_prices(item_names=...)`, `get_tp_listings(item_names=...)`, `get_crafting_recipes`, and `check_unlocks(category="skins", query=...)` resolve against your local SQLite `item_cache` (numeric IDs always fetch live from `/v2/items` or `/v2/skins`).

You can populate `item_cache` incrementally using the built-in polite, rate-limited sync command (safe to interrupt with `Ctrl+C` and resume later — already-cached IDs are skipped):

```bash
# Fast: sync all tradable items listed on /v2/commerce/prices (~30k items)
./target/release/guild-wars-2-mcp --sync-items=tradable

# Complete: sync every item in /v2/items (~115k items)
./target/release/guild-wars-2-mcp --sync-items
```

Progress logs are written to `stderr`, and a JSON summary report is printed to `stdout` when complete.

## Usage

### Option 1: Desktop MCP Clients (`stdio`)

Configure your MCP host (e.g., Claude Desktop, Cursor, or another MCP-compatible client) to launch the compiled binary with `--stdio`:

```json
{
  "mcpServers": {
    "guild-wars-2": {
      "command": "/path/to/guild-wars-2-mcp/target/release/guild-wars-2-mcp",
      "args": ["--stdio"],
      "env": {
        "GW2_API_KEY": "YOUR-GW2-API-KEY-HERE",
        "CACHE_DATABASE_URL": "sqlite:///path/to/guild-wars-2-mcp/data/gw2_cache.db?mode=rwc"
      }
    }
  }
}
```

> Logs are written exclusively to `stderr` so `stdout` stays clean JSON-RPC.

### Option 2: Streamable HTTP Server

Run the server directly (defaults to Streamable HTTP):

```bash
cargo run --release -p guild-wars-2-mcp
```

- **MCP endpoint**: `http://127.0.0.1:8080/mcp`
- **Health check**: `http://127.0.0.1:8080/health`
- **Authentication header**: Pass `x-gw2-api-key: <YOUR-GW2-API-KEY>` on HTTP requests (or set `GW2_API_KEY` in the server environment as a default fallback).

## Agent Skills

Domain-specific Agent Skills live under `skills/` and follow the standard `SKILL.md` format:

- [`skills/gw2-source-routing/SKILL.md`](skills/gw2-source-routing/SKILL.md) — teaches MCP host agents when to query `guild-wars-2-mcp` vs. built-in web search (`wiki.guildwars2.com`, build sites) on the first turn, when to combine both in parallel, and how to follow batch/cache discipline and wiki guardrails.

To enable a skill in Antigravity or another `SKILL.md`-compatible agent, copy or symlink the skill folder into your agent's skills directory (for example, `~/.gemini/config/skills/gw2-source-routing`).

## Development & Testing

```bash
cargo test
```

## License

Licensed under the [GNU General Public License v3.0](LICENSE).

## Disclaimer

This is an unofficial, fan-made project and is not affiliated with, endorsed by, or sponsored by ArenaNet or NCSOFT. Guild Wars 2 and all associated logos, designs, and assets are trademarks or registered trademarks of NCSOFT Corporation.
