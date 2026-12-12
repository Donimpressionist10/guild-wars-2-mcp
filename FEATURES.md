# Features — GW2 MCP Architecture, Agent Skills & Plugin Roadmap

Planned architecture changes and domain-specific agent skills for running `guild-wars-2-mcp` as a standalone MCP server paired with an AI agent. Because skills are loaded on demand (progressive disclosure), each skill keeps baseline context lean while giving the agent exact, reliable procedures for complex Guild Wars 2 workflows.

---

## 0. MCP Architecture — Official GW2 API Only (Remove `wiki.guildwars2.com` Access)

**Why:** ArenaNet's AWS WAF (`awselb/2.0`) on `wiki.guildwars2.com` returns `HTTP 403 Forbidden` to automated AI/MCP HTTP clients and VPN IP ranges. Rather than attempting to work around wiki WAF rules, `guild-wars-2-mcp` should exclusively talk to the official `api.guildwars2.com/v2` API, while the host agent uses its built-in web search for GW2 Wiki guides, container contents, vendor costs, NPCs, Mystic Forge recipes, and event schedules.

**Scope of changes:**
- **Remove all `wiki.guildwars2.com` code from the MCP server:**
  - Remove `crates/gw2-core/src/wiki.rs` (`WikiClient`) and all Semantic MediaWiki (`action=ask`) calls.
  - Remove the `search_wiki` and `get_wiki_page` MCP tools from `crates/guild-wars-2-mcp/src/server.rs` (reducing the MCP surface to pure, reliable GW2 API v2 tools).
  - Update `Gw2McpServer::get_info` instructions to clarify that `guild-wars-2-mcp` serves official GW2 API v2 data only.
- **Decouple name-based lookups onto the official GW2 API (`api.guildwars2.com/v2`):**
  - Remove the Wiki SMW fallback from `Gw2Client::lookup_items` (`crates/gw2-core/src/gw2.rs`) so `lookup_item`, `get_tp_prices(item_names=...)`, and `get_crafting_recipes(item=...)` resolve purely against local SQLite `item_cache` + official `/v2/items`.
  - Add a polite, rate-limited, incremental catalog sync command (e.g., `guild-wars-2-mcp --sync-items` and/or `--sync-items=tradable` via `/v2/commerce/prices` + `/v2/items?ids=...`) so item-name lookups work offline in `<1ms` for the full GW2 item catalog without ever touching the Wiki.
  - Extend the same official-API-backed local indexing pattern to skins (`/v2/skins`) and achievements (`/v2/achievements`) so `check_unlocks(category="skins")` and `search_achievements` never depend on the Wiki either.

---

## 1. `gw2-crafting-and-legendaries` — Crafting & Legendary Planner

**When it activates:** Questions about crafting cost, profit, material requirements, or planning a Legendary weapon/armor/trinket/relic.

**What the skill teaches the agent:**
- **API vs. Mystic Forge boundary:** `/v2/recipes` (`get_crafting_recipes`) covers discipline recipes only; Mystic Forge recipes (Clovers, Gifts, Precursors, etc.) must be looked up via web search on `wiki.guildwars2.com`.
- **Recursive net-cost calculation:**
  1. Expand the full ingredient tree down to base materials and account-bound currencies.
  2. Check what the player already owns across bank, material storage, shared inventory, and alts (`search_owned_items`) plus wallet currencies like Spirit Shards, Karma, Laurels, Obsidian Shards, and Gift of Battle/Exploration (`get_wallet`).
  3. Price only the *remaining deficit* via `get_tp_prices`.
- **Buy vs. Craft & TP pricing discipline:**
  - Compare instant-buy (`sell_listing_price`) vs. patient buy-order (`buy_order_price`).
  - Warn when buying an intermediate crafted component is cheaper than crafting it from raw materials.
  - Flag time-gated materials (e.g., Charged Quartz Crystal, Lump of Mithrillium, Glob of Elder Spirit Residue, Provisioner Tokens, Clovers).

---

## 2. `gw2-builds-and-gear` — Character & Build Audit

**When it activates:** Questions about character gear, Fractal Agony Resistance (AR), stat optimization, missing upgrades, or preparing a character for Raids/Strikes/Fractals/WvW.

**What the skill teaches the agent:**
- **Gear inspection workflow:** Call `list_characters` → `get_character_details` to inspect every equipment slot, rarity, selected stat prefix, runes/sigils, relic, and infusions.
- **Automated gap checks:**
  - Sum total Agony Resistance across infused/attuned rings, backpiece, armor, and weapons and compare against Fractal tier thresholds (e.g., 150 AR for T4 / CM 97–100).
  - Spot empty upgrade/infusion slots, mismatched stat combinations (e.g., Power gear mixed with Condition Damage trinkets), or Exotic pieces holding back Ascended/AR progression.
  - Check whether owned Legendary Armory / bank items can fill gaps (`search_owned_items`).
- **Web cross-check:** Verify current trait/relic/rune mechanics via web search (`wiki.guildwars2.com`) rather than relying on stale memory after balance patches.

---

## 3. `gw2-daily-routine` — Daily & Weekly Briefing

**When it activates:** "What should I do today?", "Summarize my Wizard's Vault", "Quick 30-minute daily plan", or reset checklists.

**What the skill teaches the agent:**
- **Snapshot aggregation:** Combine `get_wizards_vault` (daily, weekly, special), `get_trading_post_activity` (unclaimed delivery box coins/items), and `get_wallet` (check Astral Acclaim cap of 1,300 so rewards aren't wasted).
- **Smart prioritization:**
  - Group overlapping objectives (e.g., a daily Fractal or Meta event that satisfies multiple Wizard's Vault objectives at once).
  - Highlight near-complete weekly/special objectives with high Astral Acclaim payoff.
  - Remind about unclaimed Trading Post gold/items sitting in the delivery box.

---

## 4. `gw2-economy-and-tp` — Trading Post & Wealth Analysis

**When it activates:** Questions about gold making, item prices, flipping, Trading Post orders, or evaluating account material wealth.

**What the skill teaches the agent:**
- **Accurate TP math:**
  - Always apply the 15% Trading Post fee (5% listing fee upfront + 10% exchange fee on sale): `net_sell = floor(sell_price * 0.85)`.
  - Format all coin amounts cleanly as `Xg Ys Zc`.
- **Market depth & liquidity checks:**
  - Inspect `buy_quantity` and `sell_quantity` alongside spread to warn about low-volume / thin-market traps.
- **Order audit:**
  - Cross-reference active buy orders and sell listings (`get_trading_post_activity`) against current market prices (`get_tp_prices`) to flag undercut listings or stale buy orders.
- **Material liquidation:**
  - Help identify high-value stacks sitting in Material Storage (`search_owned_items`) while respecting what the player wants to keep for crafting goals.

---

## 5. `gw2-collections-and-unlocks` — Collections, Achievements & Unlocks

**When it activates:** Tracking multi-step collections (Skyscale, Griffon, Roller Beetle, Vision, Aurora, Seasons of the Dragons, elite spec weapons), achievement hunting, or checking wardrobe unlocks.

**What the skill teaches the agent:**
- **Progress-to-guide mapping:**
  1. Look up live progress via `search_achievements` (using numeric ID or synced local achievement definitions from `/v2/achievements`).
  2. Look up the corresponding GW2 Wiki collection/achievement guide via web search (`wiki.guildwars2.com`) to map completed vs. remaining steps.
  3. Cross-check required items or currencies against `search_owned_items` and `get_wallet` so the player knows what they can turn in right now.
- **Unlock checks:** Use `check_unlocks` for mounts, dyes, minis, gliders, titles, outfits, and skins (backed by official `/v2/skins`).

---

## 6. `gw2-source-routing` — MCP vs. Web Search Routing

**When it activates:** Any Guild Wars 2 question, screenshot, item/reward choice, or lookup—ensuring the agent picks the right source on the first turn without wasted calls or guessed data.

**What the skill teaches the agent:**
- **Use `guild-wars-2-mcp` (official `api.guildwars2.com/v2`) for live account & structured game data:**
  - Account overview, wallet currencies, bank/material storage/shared inventory/character bags (`get_account_summary`, `get_wallet`, `search_owned_items`).
  - Characters, equipped gear, upgrades, infusions, and crafting disciplines (`list_characters`, `get_character_details`).
  - Wizard's Vault progress, active Trading Post orders & delivery box (`get_wizards_vault`, `get_trading_post_activity`).
  - Account unlocks & achievement progress (`check_unlocks`, `search_achievements`).
  - Live Trading Post prices, discipline crafting recipes, and exact item metadata (`get_tp_prices`, `get_crafting_recipes`, `lookup_item`).
- **Use `search_web` (`domain: "wiki.guildwars2.com"` or community sites) for game knowledge the API does not expose:**
  - Container / Hero's Choice Chest contents and drop tables.
  - Item acquisition, vendor costs, NPC locations, and enemy drops.
  - Mystic Forge recipes (not present in `/v2/recipes`).
  - Meta event schedules/timers, achievement/collection walkthroughs, boss mechanics, patch notes, and current meta builds (`snowcrows.com`, `metabattle.com`, `guildjen.com`).
- **Combine both in parallel for personalized decisions:**
  - *Example (Hero's Choice Chest / reward screenshot):* Query `search_web` for what each choice is worth/used for **in parallel** with `guild-wars-2-mcp` (`get_tp_prices`, `get_wallet`, `search_owned_items`) to recommend the best pick for the player's actual account state.
  - *Example (Crafting / Collections):* Pull live inventory/wallet/achievement state from `guild-wars-2-mcp` and step-by-step requirements or Mystic Forge recipes from `search_web`.
- **Guardrails:**
  - Never guess live TP prices, wallet balances, or owned items from memory or web search—always query `guild-wars-2-mcp`.
  - Never attempt direct `curl`/HTTP fetches to `wiki.guildwars2.com` (blocked by AWS WAF); always use `search_web`.

---

## 7. Packaging as an Antigravity Plugin

All pieces can be packaged together into a single local Antigravity plugin (e.g., `guild-wars-2-mcp`):

```text
guild-wars-2-mcp/
├── plugin.json
├── mcp_config.json                         # Launches guild-wars-2-mcp (--stdio or Streamable HTTP)
├── rules/
│   └── gw2-basics.md                       # Coin formatting, cache/batch discipline, API key hygiene
└── skills/
    ├── gw2-source-routing/SKILL.md
    ├── gw2-crafting-and-legendaries/SKILL.md
    ├── gw2-builds-and-gear/SKILL.md
    ├── gw2-daily-routine/SKILL.md
    ├── gw2-economy-and-tp/SKILL.md
    └── gw2-collections-and-unlocks/SKILL.md
```

**Benefits:**
- Toggle the entire GW2 MCP server, rules, and domain skills on/off as a single unit.
- Keeps GW2 tools and instructions completely out of non-GW2 coding sessions when disabled.
