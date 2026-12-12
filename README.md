# guild-wars-2-mcp

An unofficial, standalone Rust **Model Context Protocol (MCP)** server for **Guild Wars 2**, built with the official [`rmcp`](https://crates.io/crates/rmcp) SDK.

It connects AI assistants and MCP-compatible hosts (such as Claude Desktop, IDEs, and custom agents) to your live **Guild Wars 2 API v2** account data, Trading Post prices, crafting recipes, and the **Guild Wars 2 Wiki**, backed by a lightweight local SQLite cache.

## Features

- **Dual MCP Transports**:
  - **`stdio`** (`--stdio` or `MCP_TRANSPORT=stdio`) for desktop MCP clients and local editors.
  - **Streamable HTTP** (default, listening on `http://127.0.0.1:8080/mcp` with a `/health` endpoint) for remote/local HTTP MCP clients and multi-user setups.
- **15 GW2 & Wiki MCP Tools**:
  - **Account & Progression** *(requires GW2 API key)*:
    - `get_account_summary` — account overview, expansions, fractal level, WvW rank, playtime, and API key permissions.
    - `get_wallet` — wallet currencies (gold, karma, laurels, astral acclaim, spirit shards, map currencies) with optional filtering.
    - `search_owned_items` — search bank, material storage, shared inventory, and character bags by item name or ID.
    - `list_characters` — list characters with profession, race, level, playtime, and crafting disciplines.
    - `get_character_details` — equipped gear, upgrades, infusions, selected stats, and crafting levels.
    - `get_character_inventory` — inspect all bags and items carried by a character with bag types, item flags/binding/descriptions, material storage deposit status, vendor values, and live Trading Post prices.
    - `get_wizards_vault` — daily, weekly, and special Wizard's Vault objectives and Astral Acclaim rewards.
    - `get_trading_post_activity` — active buy orders, sell listings, and delivery box gold/items.
    - `check_unlocks` — check account unlocks (`mounts`, `dyes`, `minis`, `gliders`, `titles`, `outfits`, `skins`).
    - `search_achievements` — search account achievement progress by name or ID.
  - **Public Game Data & Wiki** *(no API key required)*:
    - `lookup_item` — look up item definitions by name or numeric ID.
    - `get_tp_prices` — live Trading Post buy/sell prices by item IDs or names.
    - `get_crafting_recipes` — crafting recipes for an output item with resolved ingredients and live Trading Post cost estimates.
    - `search_wiki` — search the official Guild Wars 2 Wiki (`wiki.guildwars2.com`).
    - `get_wiki_page` — read plain-text content and sections from a GW2 Wiki page.
- **SQLite Caching**: Caches GW2 static definitions, prices, and wiki lookups locally (`data/gw2_cache.db`) to minimize upstream API calls and speed up responses.
- **Per-Request Key Isolation (HTTP)**: In Streamable HTTP mode, clients can pass a user's key per request via the `x-gw2-api-key` HTTP header (falling back to `GW2_API_KEY` if configured).

## Workspace Layout

- `crates/gw2-core` — GW2 API v2 client, Guild Wars 2 Wiki client, formatting helpers, and SQLite cache layer.
- `crates/guild-wars-2-mcp` — standalone MCP server binary exposing all tools over `stdio` and Streamable HTTP.

## Prerequisites

- [Rust toolchain](https://rustup.rs/) (edition 2024)
- A Guild Wars 2 API key from [account.arena.net/applications](https://account.arena.net/applications) (required only for account-scoped tools; grant the scopes you want to query, such as `account`, `inventories`, `characters`, `wallet`, `tradingpost`, `unlocks`, `progression`).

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

## Development & Testing

```bash
cargo test
```

## License

Licensed under the [GNU General Public License v3.0](LICENSE).

## Disclaimer

This is an unofficial, fan-made project and is not affiliated with, endorsed by, or sponsored by ArenaNet or NCSOFT. Guild Wars 2 and all associated logos, designs, and assets are trademarks or registered trademarks of NCSOFT Corporation.
