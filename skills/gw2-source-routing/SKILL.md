---
name: gw2-source-routing
description: >-
  Route Guild Wars 2 questions on the first turn between the guild-wars-2-mcp
  server (live account state, Trading Post prices, item definitions, discipline
  crafting) and web search (GW2 Wiki guides, Mystic Forge recipes, container
  contents, vendor costs, meta builds). Use this skill for any Guild Wars 2
  gameplay, account, crafting, economy, build, or progression question to avoid
  wasted tool calls, guessed live data, or blocked wiki fetches.
---

# Guild Wars 2 Source Routing (MCP vs. Web Search)

Choose the right data source on the **first turn** for every Guild Wars 2 request:

- **`guild-wars-2-mcp`** (`api.guildwars2.com/v2`) is the source of truth for **live account state**, **live Trading Post prices**, **official item definitions**, **discipline crafting recipes**, and **today's daily/weekly resets**.
- **`search_web`** (`wiki.guildwars2.com` and community build/economy sites) is the source of truth for **game knowledge the API does not expose**: container/chest contents, Mystic Forge recipes, vendor costs, NPC locations, walkthroughs, event timers, and meta builds.
- For **personalized decisions** (choice chests, crafting plans, build audits, collection guides), call `guild-wars-2-mcp` and `search_web` **in parallel** on the first turn.

---

## 1. Quick Routing Matrix

### Route to `guild-wars-2-mcp`

| Need | Tool(s) | Key Notes |
| :--- | :--- | :--- |
| Account overview, expansions, fractal level, WvW rank, API scopes | `get_account_summary` | Check permissions here if another tool reports a scope error. |
| Gold, karma, laurels, spirit shards, Astral Acclaim, map currencies | `get_wallet` | Pass `filters: [...]` to batch multiple currencies in one call. |
| Owned items in bank, material storage, shared slots, character bags | `search_owned_items` | Batch via `queries: [...]`. Narrow with `locations` (`"bank"`, `"materials"`, `"shared"`, `"characters"`, `"character:<name>"`). Excludes Legendary Armory. |
| Character roster & crafting disciplines | `list_characters` | Call first when the exact `character_name` is unknown. |
| Equipped gear, upgrades, stats, equipment tabs & build templates | `get_character_details` | Includes `equipment_tabs` and `build_tabs` by default (`include_tabs: true`; requires `builds` or `inventories` for equipment tabs and `builds` for build tabs). |
| Character bag contents & inventory triage | `get_character_inventory` | Includes bag slot usage, depositability, vendor values, and live TP prices by default (`include_tp_prices: true`). |
| Legendary Armory unlocks & copy counts | `get_legendary_armory` | Filter by `category` (e.g. `"Weapon"`, `"Armor"`, `"Relic"`) or `query`. Required because armory items do not appear in `search_owned_items`. |
| Wizard's Vault objectives & reward shop stock | `get_wizards_vault` | Set `include_listings: true` (plus optional `listing_type` / `only_available`) for Astral Acclaim shop planning. |
| Today's Daily & Recommended Fractals | `get_daily_fractals` | Works without an API key; auto-annotates account completion when `progression` scope is present. |
| Daily & weekly reset lockouts | `get_daily_weekly_progress` | Covers `worldbosses`, `mapchests`, `dailycrafting`, `dungeons`, `raids` (filter via `categories`). |
| Mastery tracks, tiers & Mastery Point balances | `get_masteries` | Filter by `region` or `query`. |
| Remaining Mastery Point sources & Insights per region | `get_mastery_point_sources` | Pass `region` (e.g. `"Desert"` / `"Path of Fire"`, `"Maguuma"`, `"Tyria"`, `"Jade"`, `"Sky"`, `"Wild"`, `"Magic"`). Surfaces uncollected open-world Insights and nearly-completed MP achievements across all categories (`only_incomplete` defaults to `true`; filter with `source_type: "insights"|"achievements"` or `query`). Works without an API key and auto-annotates progress when `progression` scope is present. |
| Active TP buy orders, sell listings, delivery box & 90-day history | `get_trading_post_activity` | Requires `tradingpost` scope. Set `include_history: true` (plus optional `history_limit` / `history_page`) for completed 90-day buy/sell history. |
| Account unlocks (mounts, dyes, minis, gliders, titles, outfits, novelties, skins) | `check_unlocks` | Pass `category` and optional `query` (`query` filters dyes/minis/gliders/titles/outfits/novelties by name — plus exact slot `Chair`/`HeldItem`/`Miscellaneous`/`Music`/`Tonic` for `novelties`; for `skins`, accepts comma-separated numeric skin IDs or a name substring via local `item_cache`; `mounts` returns all unlocked mounts). |
| Browse achievement groups & categories (festivals, collections, dailies) | `list_achievement_categories` | Public (no API key). Filter by `group` (e.g. `"Festivals"`) or `query` (e.g. `"wintersday"`) to discover category IDs. |
| Full category achievements, collections & AP breakdown | `get_achievement_category` | Pass category ID or name (e.g. `"Wintersday Traditions"`). Surfaces 0-progress achievements, tiers, AP earned/remaining, repeatable caps, prerequisites, rewards, and resolved collection `bits` (supports `only_incomplete: true`, `only_mastery_points: true`, `include_bits`). Auto-annotates account progress when `progression` scope is present. |
| Achievement completion & progress by name or ID | `search_achievements` | Batch via `queries: [...]` (names of tracked achievements or numeric IDs). Returns tiers, AP, repeatable progress, prerequisites, rewards, and resolved collection `bits` (`include_bits`). |
| Exact item metadata (rarity, type, stats, flags, chat link) | `lookup_item` | Numeric ID queries `/v2/items` live; name queries use local `item_cache`. |
| Live Trading Post buy/sell prices | `get_tp_prices` | Batch via `item_ids: [...]` (preferred) or `item_names: [...]` (uses local `item_cache`). |
| Live Trading Post order-book depth (buy/sell price ladders) | `get_tp_listings` | Public (no API key). Batch up to 25 items via `item_ids` / `item_names` with configurable `depth` (1–50, default 10) and cumulative quantities. |
| Live Gem ↔ Gold exchange rates | `get_gem_exchange` | Public (no API key). Omit args for both directions (100g → gems & 100 gems → gold + 100/400/800 gem benchmarks), or pass `coins_copper` / `gems`. |
| **Discipline** crafting recipes & TP ingredient costs | `get_crafting_recipes` | Covers `/v2/recipes` only (Armorsmith, Weaponsmith, Chef, etc.). **Does not include Mystic Forge recipes.** |

### Route to `search_web`

Use the host agent's built-in `search_web` tool (preferring `wiki.guildwars2.com` for game facts and `snowcrows.com`, `metabattle.com`, `hardstuck.gg`, `guildjen.com`, or `fast.farming-community.eu` for meta builds and gold-per-hour analysis) for:

- **Container & Hero's Choice Chest contents** (drop tables, selectable options, salvage tables).
- **Mystic Forge recipes** (Mystic Clovers, Legendary Gifts, Precursors, material promotions, stat-swapping).
- **Item acquisition, vendor costs & NPC locations** (heart vendors, map currency merchants, exchange rates).
- **Achievement & collection walkthroughs** (specific steps, hidden prerequisites, jumping puzzles, mastery insight locations).
- **Event & World Boss timers / meta mechanics** (spawn schedules, phase mechanics, lane strategies).
- **Meta builds & rotations** (traits, gear stats, runes, sigils, relics, food/utility, DPS/boon benchmarks).
- **Patch changes & undocumented API gaps** (e.g., Home Instance nodes / Homestead glyphs not currently exposed via MCP).

---

## 2. Parallel Combination Patterns

For requests that blend **game context** with **account or market state**, dispatch MCP and `search_web` in the same turn:

| User Request Pattern | First-Turn MCP Calls | First-Turn `search_web` Queries |
| :--- | :--- | :--- |
| **Choice chest / container pick** ("What should I take from the Amnytas Hero's Choice Chest?") | `get_wallet` / `search_owned_items` if account-bound options may matter; follow up with one batched `get_tp_prices` once contents are confirmed. | `"Amnytas Hero's Choice Chest" site:wiki.guildwars2.com` |
| **Legendary / Mystic Forge crafting plan** ("How close am I to crafting Vision / Twilight?") | `get_legendary_armory`, `get_wallet`, `search_owned_items` for known core staples (Ectoplasm, Mystic Coin, Mystic Clover, Obsidian Shard). | `"<Legendary name>" recipe site:wiki.guildwars2.com` |
| **Character build & gear audit** ("How does my Guardian compare to current meta Firebrand?") | `get_character_details` (or `list_characters` if name unknown) + `get_legendary_armory`. | `"Firebrand" build site:snowcrows.com` (or `metabattle.com` for WvW/PvP/open world) |
| **Collection / festival achievement planning** ("What am I missing for Skyscale / Wintersday?") | `list_achievement_categories(query=...)` -> `get_achievement_category(category=..., only_incomplete=true)` (or `search_achievements(queries=[...])` for known IDs) + `get_wallet` / `search_owned_items` as relevant. | `"<Collection or Festival name>" walkthrough site:wiki.guildwars2.com` |
| **Easiest next Mastery Points** ("What are the easiest Path of Fire mastery points I can grab next?") | `get_masteries(region=...)` + `get_mastery_point_sources(region=..., only_incomplete=true)` (checks unlocked mounts/tracks and surfaces uncollected Insights & nearly-done achievements first). | `"<Region>" mastery insight guide OR "<Insight name>" site:wiki.guildwars2.com` |
| **Daily / weekly routine** ("What should I do before reset?") | `get_wizards_vault`, `get_daily_fractals`, `get_daily_weekly_progress`. | Only needed if the user asks for upcoming meta event spawn times or guides. |
| **Inventory / bag cleanup** ("What in my Warrior's bags can I sell or trash?") | `get_character_inventory(character_name=...)`. | Only for ambiguous trophies/containers whose item description does not clarify collection value. |

---

## 3. Efficiency & Cache Discipline

1. **Always batch multi-item queries**:
   - Pass arrays to `search_owned_items(queries=[...])`, `get_wallet(filters=[...])`, `search_achievements(queries=[...])`, `get_tp_prices(item_ids=[...])`, and `get_tp_listings(item_ids=[...])` in a single tool call rather than looping one item at a time.
2. **Scope `search_owned_items` with `locations`**:
   - When the user asks only about bank or material storage, pass `locations: ["bank", "materials"]` instead of scanning every character's bags.
3. **Respect the 150s authenticated cache**:
   - Leave `force_refresh` omitted (`false`) by default.
   - Pass `force_refresh: true` **only** when the user explicitly reports a recent in-game change (bought/sold, crafted, looted, swapped gear) or asks for a live refresh.
4. **Recover cleanly from local `item_cache` misses**:
   - Name-based lookups in `lookup_item`, `get_tp_prices(item_names=...)`, `get_tp_listings(item_names=...)`, `get_crafting_recipes`, and `check_unlocks(category="skins", query=...)` resolve against the local SQLite `item_cache`.
   - If a name lookup returns empty or a not-found error, find the numeric GW2 item ID via `search_web` on `wiki.guildwars2.com` and re-call the MCP tool with the numeric ID (which fetches `/v2/items` live). Optionally note that `--sync-items=tradable` or `--sync-items` populates the local catalog.
5. **Surface missing API key scopes transparently**:
   - If an MCP tool fails due to a missing permission (e.g., `builds`, `progression`, `tradingpost`, `unlocks`), report the exact missing scope to the user and do not guess the unavailable account data.

---

## 4. Guardrails

- **Never guess live data**: Do not fabricate or estimate live TP prices, currency balances, item counts, achievement status, unlocks, or reset lockouts from memory. Always query `guild-wars-2-mcp`.
- **Never directly fetch `wiki.guildwars2.com`**: Do **not** use `curl`, `wget`, Python HTTP clients, or direct page fetches against `wiki.guildwars2.com` (automated requests are blocked by AWS WAF). Always use `search_web`.
- **Do not confuse discipline recipes with Mystic Forge recipes**: If `get_crafting_recipes` returns no recipes for an item, assume it may be a Mystic Forge, vendor, or drop-only item and check `search_web` on `wiki.guildwars2.com`.
- **Check both storage and Legendary Armory**: Before concluding a user does not own a legendary item, verify `get_legendary_armory` in addition to `search_owned_items`.
