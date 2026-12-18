use gw2_core::{CoreError, Gw2Client};
use rmcp::{
    ErrorData as McpError, ServerHandler,
    handler::server::{router::tool::ToolRouter, wrapper::Parameters},
    model::{CallToolResult, ContentBlock, Implementation, ServerCapabilities, ServerConfig},
    service::{RequestContext, RoleServer},
    tool, tool_handler, tool_router,
};
use schemars::JsonSchema;
use serde::Deserialize;

pub const GW2_API_KEY_HEADER: &str = "x-gw2-api-key";
const MAX_TP_PRICE_ITEMS: usize = 200;
const MAX_TP_LISTING_ITEMS: usize = 25;

#[derive(Clone)]
pub struct Gw2McpServer {
    gw2: Gw2Client,
    default_api_key: Option<String>,
    tool_router: ToolRouter<Self>,
}

// === Tool Parameter Schemas ===

fn deserialize_null_bool_default<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Option::<bool>::deserialize(deserializer)?.unwrap_or(false))
}

fn deserialize_null_bool_default_true<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Option::<bool>::deserialize(deserializer)?.unwrap_or(true))
}

fn deserialize_null_vec_default<'de, D, T>(deserializer: D) -> Result<Vec<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Ok(Option::<Vec<T>>::deserialize(deserializer)?.unwrap_or_default())
}

#[derive(Debug, Default, Deserialize, JsonSchema)]
pub struct RefreshArgs {
    /// Bypass the local short-TTL account cache and fetch fresh data from the GW2 API (default: false).
    #[serde(default, deserialize_with = "deserialize_null_bool_default")]
    pub force_refresh: bool,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct WalletArgs {
    /// Optional currency name substrings to filter by (e.g. ["coin", "karma", "laurel", "astral"]). Leave empty for all non-zero currencies.
    #[serde(default)]
    pub filters: Vec<String>,
    /// Bypass the local short-TTL account cache and fetch fresh data from the GW2 API (default: false).
    #[serde(default, deserialize_with = "deserialize_null_bool_default")]
    pub force_refresh: bool,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct SearchOwnedItemsArgs {
    /// One or more item name substrings (e.g. ["ectoplasm", "mystic coin"]) or numeric GW2 item IDs.
    pub queries: Vec<String>,
    /// Optional storage locations to search: "bank", "materials", "shared", "characters", or "character:<name>" (e.g. ["bank", "materials", "character:Gunnar"]). Defaults to all locations when omitted or empty.
    #[serde(default, deserialize_with = "deserialize_null_vec_default")]
    pub locations: Vec<String>,
    /// Legacy flag to include all character bags when 'locations' is omitted or empty (default: true). Ignored when 'locations' is non-empty. Requires 'characters' permission.
    #[serde(default = "default_true")]
    pub include_characters: bool,
    /// Bypass the local short-TTL account cache and fetch fresh data from the GW2 API (default: false).
    #[serde(default, deserialize_with = "deserialize_null_bool_default")]
    pub force_refresh: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct CharacterDetailsArgs {
    /// Exact character name (call list_characters first if unsure).
    pub character_name: String,
    /// Include all equipment templates (equipment_tabs) and build templates (build_tabs) with resolved specializations, traits, and skills when the API key has 'builds' permission (default: true).
    #[serde(
        default = "default_true",
        deserialize_with = "deserialize_null_bool_default_true"
    )]
    pub include_tabs: bool,
    /// Bypass the local short-TTL account cache and fetch fresh data from the GW2 API (default: false).
    #[serde(default, deserialize_with = "deserialize_null_bool_default")]
    pub force_refresh: bool,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct CharacterInventoryArgs {
    /// Exact character name (call list_characters first if unsure).
    pub character_name: String,
    /// Include live Trading Post buy/sell prices for unbound tradable items (default: true).
    #[serde(default = "default_true")]
    pub include_tp_prices: bool,
    /// Optional filter by item type substring (e.g. "Junk", "Trophy", "Consumable", "Container", "Armor", "Weapon", "CraftingMaterial").
    #[serde(default)]
    pub item_type: Option<String>,
    /// Optional filter by rarity substring (e.g. "Junk", "Basic", "Fine", "Masterwork", "Rare", "Exotic", "Ascended", "Legendary").
    #[serde(default)]
    pub rarity: Option<String>,
    /// Bypass the local short-TTL account cache and fetch fresh data from the GW2 API (default: false).
    #[serde(default, deserialize_with = "deserialize_null_bool_default")]
    pub force_refresh: bool,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct CheckUnlocksArgs {
    /// Unlock category: "mounts", "dyes", "minis", "gliders", "titles", "outfits", "novelties", or "skins".
    pub category: String,
    /// Optional filter to check specific unlocks: name substring for dyes/minis/gliders/titles/outfits/novelties (for "novelties", also matches exact slot names: Chair, HeldItem, Miscellaneous, Music, Tonic), or for "skins" either comma-separated numeric skin IDs (e.g. "6245,6246") or a name substring resolved via local item_cache.
    #[serde(default)]
    pub query: Option<String>,
    /// Bypass the local short-TTL account cache and fetch fresh data from the GW2 API (default: false).
    #[serde(default, deserialize_with = "deserialize_null_bool_default")]
    pub force_refresh: bool,
}

#[derive(Debug, Default, Deserialize, JsonSchema)]
pub struct ListAchievementCategoriesArgs {
    /// Optional achievement group name substring or UUID filter (e.g. "Festivals", "Collections", "Story Journal").
    #[serde(default)]
    pub group: Option<String>,
    /// Optional substring matching group name, category name, or category description (e.g. "wintersday", "festival", "skyscale", "daily").
    #[serde(default)]
    pub query: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct AchievementCategoryArgs {
    /// Numeric GW2 achievement category ID (e.g. "98") or category name / unique substring (e.g. "Wintersday Traditions", "Winter's Presence", "Wintersday Daily"). Call list_achievement_categories first if unsure.
    pub category: String,
    /// When true (and account progress is available), omit non-repeatable completed achievements and AP-capped repeatables so only actionable achievements remain (default: false).
    #[serde(default, deserialize_with = "deserialize_null_bool_default")]
    pub only_incomplete: bool,
    /// When true, only return achievements that award a Mastery Point (default: false).
    #[serde(default, deserialize_with = "deserialize_null_bool_default")]
    pub only_mastery_points: bool,
    /// Include resolved collection/checklist bits (item, skin, mini, text names + done status) for incomplete achievements (default: true).
    #[serde(
        default = "default_true",
        deserialize_with = "deserialize_null_bool_default_true"
    )]
    pub include_bits: bool,
    /// Bypass the local short-TTL account cache and fetch fresh data from the GW2 API (default: false).
    #[serde(default, deserialize_with = "deserialize_null_bool_default")]
    pub force_refresh: bool,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct SearchAchievementsArgs {
    /// One or more achievement name substrings or numeric achievement IDs.
    pub queries: Vec<String>,
    /// Include resolved collection/checklist bits (item, skin, mini, text names + done status) for incomplete matched achievements (default: true).
    #[serde(
        default = "default_true",
        deserialize_with = "deserialize_null_bool_default_true"
    )]
    pub include_bits: bool,
    /// Bypass the local short-TTL account cache and fetch fresh data from the GW2 API (default: false).
    #[serde(default, deserialize_with = "deserialize_null_bool_default")]
    pub force_refresh: bool,
}

#[derive(Debug, Default, Deserialize, JsonSchema)]
pub struct WizardsVaultArgs {
    /// Include the account's Wizard's Vault reward shop listings with resolved item names, Astral Acclaim costs, and remaining stock (default: false). Automatically enabled when listing_type or only_available is set.
    #[serde(default, deserialize_with = "deserialize_null_bool_default")]
    pub include_listings: bool,
    /// Optional shop category filter: "Featured", "Normal", or "Legacy" (case-insensitive).
    #[serde(default)]
    pub listing_type: Option<String>,
    /// When returning shop listings, omit sold-out rewards so only still-purchasable items are shown (default: false).
    #[serde(default, deserialize_with = "deserialize_null_bool_default")]
    pub only_available: bool,
    /// Bypass the local short-TTL account cache and fetch fresh data from the GW2 API (default: false).
    #[serde(default, deserialize_with = "deserialize_null_bool_default")]
    pub force_refresh: bool,
}

#[derive(Debug, Default, Deserialize, JsonSchema)]
pub struct DailyWeeklyProgressArgs {
    /// Optional subset of reset trackers to fetch: "worldbosses", "mapchests", "dailycrafting", "dungeons", "raids". Leave empty for all 5.
    #[serde(default, deserialize_with = "deserialize_null_vec_default")]
    pub categories: Vec<String>,
    /// Bypass the local short-TTL account cache and fetch fresh data from the GW2 API (default: false).
    #[serde(default, deserialize_with = "deserialize_null_bool_default")]
    pub force_refresh: bool,
}

#[derive(Debug, Default, Deserialize, JsonSchema)]
pub struct MasteriesArgs {
    /// Optional mastery region or expansion filter (e.g. "Tyria", "Maguuma", "Heart of Thorns", "Desert", "Tundra", "Jade", "Sky", "Wild", "Magic").
    #[serde(default)]
    pub region: Option<String>,
    /// Optional substring filter matching mastery track names or individual tier names (e.g. "gliding", "jade bot", "rift", "fractal").
    #[serde(default)]
    pub query: Option<String>,
    /// Bypass the local short-TTL account cache and fetch fresh data from the GW2 API (default: false).
    #[serde(default, deserialize_with = "deserialize_null_bool_default")]
    pub force_refresh: bool,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct MasteryPointSourcesArgs {
    /// Mastery region or expansion to list Mastery Point sources for (e.g. "Tyria", "Maguuma", "Heart of Thorns", "Desert", "Path of Fire", "Tundra", "Icebrood Saga", "Jade", "End of Dragons", "Sky", "Secrets of the Obscure", "Wild", "Janthir Wilds", "Magic", "Visions of Eternity").
    pub region: String,
    /// When true (and account progress is available), omit already-earned Mastery Point achievements so only remaining obtainable points are returned (default: true).
    #[serde(
        default = "default_true",
        deserialize_with = "deserialize_null_bool_default_true"
    )]
    pub only_incomplete: bool,
    /// Optional filter by source type: "all" (default), "insights" (open-world Mastery Insight commune points only), or "achievements" (non-insight achievements only).
    #[serde(default)]
    pub source_type: Option<String>,
    /// Optional substring filter matching achievement name, category name, group name, or requirement (e.g. "Crystal Oasis", "Daybreak", "Griffon", "story").
    #[serde(default)]
    pub query: Option<String>,
    /// Include resolved collection/checklist bits for incomplete matched achievements (default: false to keep cross-category responses compact; set true when narrowing with query).
    #[serde(default, deserialize_with = "deserialize_null_bool_default")]
    pub include_bits: bool,
    /// Bypass the local short-TTL account cache and fetch fresh account progress from the GW2 API (default: false).
    #[serde(default, deserialize_with = "deserialize_null_bool_default")]
    pub force_refresh: bool,
}

#[derive(Debug, Default, Deserialize, JsonSchema)]
pub struct LegendaryArmoryArgs {
    /// Optional item category, weapon/armor subtype, or armor weight filter (e.g. "Weapon", "Armor", "Trinket", "Back", "Rune", "Sigil", "Relic", "Axe", "Sword", "Heavy").
    #[serde(default)]
    pub category: Option<String>,
    /// Optional name, subtype, weight class, or numeric item ID filter (e.g. "Bolt", "ShortBow", "30699").
    #[serde(default)]
    pub query: Option<String>,
    /// Bypass the local short-TTL account cache and fetch fresh data from the GW2 API (default: false).
    #[serde(default, deserialize_with = "deserialize_null_bool_default")]
    pub force_refresh: bool,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct LookupItemArgs {
    /// Item name (e.g. "Glob of Ectoplasm") or numeric GW2 item ID.
    pub query: String,
    /// Max number of matching items to return (1-20, default 8).
    #[serde(default = "default_limit_8")]
    pub limit: usize,
}

fn default_limit_8() -> usize {
    8
}

fn default_listing_depth() -> usize {
    10
}

fn deserialize_null_listing_depth<'de, D>(deserializer: D) -> Result<usize, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Option::<usize>::deserialize(deserializer)?.unwrap_or_else(default_listing_depth))
}

#[derive(Debug, Default, Deserialize, JsonSchema)]
pub struct TradingPostActivityArgs {
    /// Include completed buy and sell transaction history from the past 90 days (default: false). Automatically enabled when history_limit or history_page is set.
    #[serde(default, deserialize_with = "deserialize_null_bool_default")]
    pub include_history: bool,
    /// Maximum number of historical buy and sell transactions to return per side (1-200, default: 30).
    #[serde(default)]
    pub history_limit: Option<usize>,
    /// Zero-indexed pagination page for historical transactions (default: 0, most recent transactions first).
    #[serde(default)]
    pub history_page: Option<u32>,
    /// Bypass the local short-TTL account cache and fetch fresh data from the GW2 API (default: false).
    #[serde(default, deserialize_with = "deserialize_null_bool_default")]
    pub force_refresh: bool,
}

#[derive(Debug, Default, Deserialize, JsonSchema)]
pub struct GemExchangeArgs {
    /// Amount of coins in copper to convert into gems via /v2/commerce/exchange/coins (10,000 copper = 1g; e.g. 1000000 for 100g). Omit both coins_copper and gems to fetch a snapshot of both directions (100g -> gems and 100 gems -> gold).
    #[serde(default)]
    pub coins_copper: Option<u64>,
    /// Number of gems to convert into gold via /v2/commerce/exchange/gems (e.g. 100, 400, 800). Omit both coins_copper and gems to fetch a snapshot of both directions.
    #[serde(default)]
    pub gems: Option<u64>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct TpPricesArgs {
    /// List of numeric GW2 item IDs (e.g. [19721, 19976]). You can also supply item_names instead.
    #[serde(default, deserialize_with = "deserialize_null_vec_default")]
    pub item_ids: Vec<u64>,
    /// Optional item names to resolve to IDs automatically before checking Trading Post prices.
    #[serde(default, deserialize_with = "deserialize_null_vec_default")]
    pub item_names: Vec<String>,
}

#[derive(Debug, Default, Deserialize, JsonSchema)]
pub struct TpListingsArgs {
    /// List of numeric GW2 item IDs (e.g. [19721, 19976], max 25 unique items per call). You can also supply item_names instead.
    #[serde(default, deserialize_with = "deserialize_null_vec_default")]
    pub item_ids: Vec<u64>,
    /// Optional item names to resolve to IDs automatically from local SQLite item_cache before checking order-book depth.
    #[serde(default, deserialize_with = "deserialize_null_vec_default")]
    pub item_names: Vec<String>,
    /// Maximum number of buy and sell price levels (tiers) to return per side (1-50, default: 10).
    #[serde(
        default = "default_listing_depth",
        deserialize_with = "deserialize_null_listing_depth"
    )]
    pub depth: usize,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct CraftingRecipesArgs {
    /// Numeric GW2 item ID OR cached item name of the crafted output item.
    pub item: String,
}

// === Helpers ===

impl Gw2McpServer {
    pub fn new(gw2: Gw2Client, default_api_key: Option<String>) -> Self {
        Self {
            gw2,
            default_api_key,
            tool_router: Self::tool_router(),
        }
    }

    /// Extract the user's GW2 API key from HTTP request headers (Streamable HTTP) or fallback env (stdio).
    fn resolve_api_key(&self, ctx: &RequestContext<RoleServer>) -> Result<String, CoreError> {
        if let Some(parts) = ctx.extensions.get::<http::request::Parts>()
            && let Some(val) = parts
                .headers
                .get(GW2_API_KEY_HEADER)
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
        {
            return Ok(val.to_string());
        }
        if let Some(ref fallback) = self.default_api_key {
            let trimmed = fallback.trim();
            if !trimmed.is_empty() {
                return Ok(trimmed.to_string());
            }
        }
        Err(CoreError::MissingApiKey)
    }

    fn ok_json(val: serde_json::Value) -> Result<CallToolResult, McpError> {
        let text = serde_json::to_string_pretty(&val).unwrap_or_else(|_| val.to_string());
        Ok(CallToolResult::success(vec![ContentBlock::text(text)]))
    }

    fn tool_err(err: CoreError) -> Result<CallToolResult, McpError> {
        Ok(CallToolResult::error(vec![ContentBlock::text(err.to_string())]))
    }

    async fn resolve_tp_item_ids(
        &self,
        item_ids: Vec<u64>,
        item_names: &[String],
        max_items: usize,
        tool_name: &str,
    ) -> Result<(Vec<u64>, Vec<String>), CoreError> {
        if item_names.len() > max_items {
            return Err(CoreError::Other(format!(
                "Too many item_names requested ({}); maximum is {max_items} per {tool_name} call.",
                item_names.len()
            )));
        }
        if item_ids.len() > max_items {
            return Err(CoreError::Other(format!(
                "Too many item_ids requested ({}); maximum is {max_items} per {tool_name} call.",
                item_ids.len()
            )));
        }

        let mut seen = std::collections::HashSet::new();
        let mut resolved = Vec::new();
        for id in item_ids {
            if seen.insert(id) {
                resolved.push(id);
            }
        }

        let mut unresolved = Vec::new();
        for raw_name in item_names {
            let trimmed = raw_name.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Ok(id) = trimmed.parse::<u64>() {
                if seen.insert(id) {
                    resolved.push(id);
                }
                continue;
            }
            let found = self.gw2.lookup_items(trimmed, 3).await?;
            if let Some(first) = found.first() {
                if seen.insert(first.id) {
                    resolved.push(first.id);
                }
            } else {
                unresolved.push(trimmed.to_string());
            }
        }

        if resolved.len() > max_items {
            return Err(CoreError::Other(format!(
                "Too many items requested ({}); maximum is {max_items} per {tool_name} call.",
                resolved.len()
            )));
        }
        if resolved.is_empty() {
            return Err(CoreError::NotFound(
                "No matching items found in local SQLite item_cache. Supply numeric item_ids or run `guild-wars-2-mcp --sync-items=tradable` to populate the local item catalog.".into(),
            ));
        }

        Ok((resolved, unresolved))
    }
}

#[tool_router]
impl Gw2McpServer {
    #[tool(description = "Get the user's Guild Wars 2 account overview: account name, expansions owned, fractal level, WvW rank, playtime, and active GW2 API key permissions.")]
    async fn get_account_summary(
        &self,
        ctx: RequestContext<RoleServer>,
        Parameters(args): Parameters<RefreshArgs>,
    ) -> Result<CallToolResult, McpError> {
        let key = match self.resolve_api_key(&ctx) {
            Ok(k) => k,
            Err(e) => return Self::tool_err(e),
        };
        match self.gw2.get_account_summary(&key, args.force_refresh).await {
            Ok(data) => Self::ok_json(data),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Get the user's GW2 wallet currencies (gold/coin, karma, laurels, astral acclaim, spirit shards, map currencies, etc.), optionally filtered by one or more currency name substrings.")]
    async fn get_wallet(
        &self,
        ctx: RequestContext<RoleServer>,
        Parameters(args): Parameters<WalletArgs>,
    ) -> Result<CallToolResult, McpError> {
        let key = match self.resolve_api_key(&ctx) {
            Ok(k) => k,
            Err(e) => return Self::tool_err(e),
        };
        match self
            .gw2
            .get_wallet(&key, &args.filters, args.force_refresh)
            .await
        {
            Ok(data) => Self::ok_json(serde_json::json!({ "currencies": data })),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Search the user's bank, material storage, shared inventory, and character bags for one or more item names or numeric item IDs in a single call. Optionally filter by storage locations (\"bank\", \"materials\", \"shared\", \"characters\", or \"character:<name>\") to only fetch the needed endpoints. Returns grouped counts and locations per query.")]
    async fn search_owned_items(
        &self,
        ctx: RequestContext<RoleServer>,
        Parameters(args): Parameters<SearchOwnedItemsArgs>,
    ) -> Result<CallToolResult, McpError> {
        let key = match self.resolve_api_key(&ctx) {
            Ok(k) => k,
            Err(e) => return Self::tool_err(e),
        };
        match self
            .gw2
            .search_owned_items(
                &key,
                &args.queries,
                args.include_characters,
                &args.locations,
                args.force_refresh,
            )
            .await
        {
            Ok(results) => Self::ok_json(serde_json::json!({
                "results": results,
            })),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "List all characters on the user's GW2 account with profession, race, level, playtime, and crafting disciplines.")]
    async fn list_characters(
        &self,
        ctx: RequestContext<RoleServer>,
        Parameters(args): Parameters<RefreshArgs>,
    ) -> Result<CallToolResult, McpError> {
        let key = match self.resolve_api_key(&ctx) {
            Ok(k) => k,
            Err(e) => return Self::tool_err(e),
        };
        match self.gw2.list_characters(&key, args.force_refresh).await {
            Ok(chars) => Self::ok_json(serde_json::json!({ "characters": chars })),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Get detailed information for a specific GW2 character including equipped gear (with item types/subtypes, upgrades, infusions, selected stats), crafting levels, and optionally all equipment templates (equipment_tabs) and build templates (build_tabs) with resolved specializations, traits, and skills.")]
    async fn get_character_details(
        &self,
        ctx: RequestContext<RoleServer>,
        Parameters(args): Parameters<CharacterDetailsArgs>,
    ) -> Result<CallToolResult, McpError> {
        let key = match self.resolve_api_key(&ctx) {
            Ok(k) => k,
            Err(e) => return Self::tool_err(e),
        };
        match self
            .gw2
            .get_character_details(
                &key,
                &args.character_name,
                args.include_tabs,
                args.force_refresh,
            )
            .await
        {
            Ok(data) => Self::ok_json(data),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Inspect all bags and items carried by a specific GW2 character, including bag types/slot usage, item rarity/type/binding/flags/descriptions, material storage deposit status, vendor values, and live Trading Post prices. Ideal for inventory triage and bag cleanup.")]
    async fn get_character_inventory(
        &self,
        ctx: RequestContext<RoleServer>,
        Parameters(args): Parameters<CharacterInventoryArgs>,
    ) -> Result<CallToolResult, McpError> {
        let key = match self.resolve_api_key(&ctx) {
            Ok(k) => k,
            Err(e) => return Self::tool_err(e),
        };
        match self
            .gw2
            .get_character_inventory(
                &key,
                &args.character_name,
                args.include_tp_prices,
                args.item_type.as_deref(),
                args.rarity.as_deref(),
                args.force_refresh,
            )
            .await
        {
            Ok(data) => Self::ok_json(data),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Get the user's current Wizard's Vault season info, daily/weekly/special objectives with progress and Astral Acclaim rewards, and optionally reward shop listings with remaining purchase limits.")]
    async fn get_wizards_vault(
        &self,
        ctx: RequestContext<RoleServer>,
        Parameters(args): Parameters<WizardsVaultArgs>,
    ) -> Result<CallToolResult, McpError> {
        let key = match self.resolve_api_key(&ctx) {
            Ok(k) => k,
            Err(e) => return Self::tool_err(e),
        };
        match self
            .gw2
            .get_wizards_vault(
                &key,
                args.include_listings,
                args.listing_type.as_deref(),
                args.only_available,
                args.force_refresh,
            )
            .await
        {
            Ok(data) => Self::ok_json(data),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Get today's active Daily and Daily Recommended Fractals from the official GW2 API. Works without an API key, and automatically annotates account completion status and fractal level when an API key with 'progression' scope is configured.")]
    async fn get_daily_fractals(
        &self,
        ctx: RequestContext<RoleServer>,
        Parameters(args): Parameters<RefreshArgs>,
    ) -> Result<CallToolResult, McpError> {
        let key = self.resolve_api_key(&ctx).ok();
        match self
            .gw2
            .get_daily_fractals(key.as_deref(), args.force_refresh)
            .await
        {
            Ok(data) => Self::ok_json(data),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Get the user's daily and weekly reset lockouts across World Bosses, Hero's Choice Map Chests, Daily Time-Gated Crafting, Dungeon Paths, and Weekly Raid Encounters (completed vs remaining).")]
    async fn get_daily_weekly_progress(
        &self,
        ctx: RequestContext<RoleServer>,
        Parameters(args): Parameters<DailyWeeklyProgressArgs>,
    ) -> Result<CallToolResult, McpError> {
        let key = match self.resolve_api_key(&ctx) {
            Ok(k) => k,
            Err(e) => return Self::tool_err(e),
        };
        match self
            .gw2
            .get_daily_weekly_progress(&key, &args.categories, args.force_refresh)
            .await
        {
            Ok(data) => Self::ok_json(data),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Get the user's unlocked GW2 Mastery tracks, unlocked/locked tiers, and Mastery Point balances per region, optionally filtered by region/expansion or track/tier name substring.")]
    async fn get_masteries(
        &self,
        ctx: RequestContext<RoleServer>,
        Parameters(args): Parameters<MasteriesArgs>,
    ) -> Result<CallToolResult, McpError> {
        let key = match self.resolve_api_key(&ctx) {
            Ok(k) => k,
            Err(e) => return Self::tool_err(e),
        };
        match self
            .gw2
            .get_masteries(
                &key,
                args.region.as_deref(),
                args.query.as_deref(),
                args.force_refresh,
            )
            .await
        {
            Ok(data) => Self::ok_json(data),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "List all achievements across every category that award a Mastery Point in a given region or expansion (e.g. \"Desert\" / \"Path of Fire\", \"Maguuma\" / \"Heart of Thorns\", \"Tyria\", \"Jade\", \"Sky\", \"Wild\", \"Magic\"), sorted with uncollected open-world Mastery Insights and nearly-completed achievements first. Works without an API key, and automatically annotates earned status, prerequisites, progress percentages, and region Mastery Point balances when an API key with 'progression' scope is configured.")]
    async fn get_mastery_point_sources(
        &self,
        ctx: RequestContext<RoleServer>,
        Parameters(args): Parameters<MasteryPointSourcesArgs>,
    ) -> Result<CallToolResult, McpError> {
        let key = self.resolve_api_key(&ctx).ok();
        match self
            .gw2
            .get_mastery_point_sources(
                key.as_deref(),
                &args.region,
                args.only_incomplete,
                args.source_type.as_deref(),
                args.query.as_deref(),
                args.include_bits,
                args.force_refresh,
            )
            .await
        {
            Ok(data) => Self::ok_json(data),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Get all legendary items unlocked in the user's Legendary Armory with copy counts, max armory limits, item types/subtypes (e.g. Weapon/Sword, Armor/Heavy), and optional category or query filtering.")]
    async fn get_legendary_armory(
        &self,
        ctx: RequestContext<RoleServer>,
        Parameters(args): Parameters<LegendaryArmoryArgs>,
    ) -> Result<CallToolResult, McpError> {
        let key = match self.resolve_api_key(&ctx) {
            Ok(k) => k,
            Err(e) => return Self::tool_err(e),
        };
        match self
            .gw2
            .get_legendary_armory(
                &key,
                args.category.as_deref(),
                args.query.as_deref(),
                args.force_refresh,
            )
            .await
        {
            Ok(data) => Self::ok_json(data),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Get the user's active Trading Post buy orders, sell listings, and delivery box gold/items waiting for pickup. Optionally include 90-day completed buy/sell transaction history via include_history (with optional history_limit and history_page pagination).")]
    async fn get_trading_post_activity(
        &self,
        ctx: RequestContext<RoleServer>,
        Parameters(args): Parameters<TradingPostActivityArgs>,
    ) -> Result<CallToolResult, McpError> {
        let key = match self.resolve_api_key(&ctx) {
            Ok(k) => k,
            Err(e) => return Self::tool_err(e),
        };
        match self
            .gw2
            .get_trading_post_activity(
                &key,
                args.include_history,
                args.history_limit,
                args.history_page,
                args.force_refresh,
            )
            .await
        {
            Ok(data) => Self::ok_json(data),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Check account unlocks (mounts, dyes, minis, gliders, titles, outfits, novelties, skins), optionally filtered by name (or slot for novelties, or comma-separated numeric skin IDs / cached item names for skins).")]
    async fn check_unlocks(
        &self,
        ctx: RequestContext<RoleServer>,
        Parameters(args): Parameters<CheckUnlocksArgs>,
    ) -> Result<CallToolResult, McpError> {
        let key = match self.resolve_api_key(&ctx) {
            Ok(k) => k,
            Err(e) => return Self::tool_err(e),
        };
        match self
            .gw2
            .check_unlocks(&key, &args.category, args.query.as_deref(), args.force_refresh)
            .await
        {
            Ok(data) => Self::ok_json(data),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Browse or search Guild Wars 2 achievement groups and categories (e.g. Festivals, Wintersday, Collections, Daily) from /v2/achievements/groups and /v2/achievements/categories. Works without an API key.")]
    async fn list_achievement_categories(
        &self,
        Parameters(args): Parameters<ListAchievementCategoriesArgs>,
    ) -> Result<CallToolResult, McpError> {
        match self
            .gw2
            .list_achievement_categories(args.group.as_deref(), args.query.as_deref())
            .await
        {
            Ok(data) => Self::ok_json(data),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Get all achievements and collections in a GW2 achievement category (by numeric ID or category name, e.g. \"Wintersday Traditions\" or \"Wintersday Daily\"), including 0-progress achievements, tiers, AP earned/remaining, repeatable caps, prerequisites, rewards, and resolved collection bits. Supports filtering by only_incomplete and only_mastery_points. Works without an API key, and automatically annotates account progress and category AP summaries when an API key with 'progression' scope is configured.")]
    async fn get_achievement_category(
        &self,
        ctx: RequestContext<RoleServer>,
        Parameters(args): Parameters<AchievementCategoryArgs>,
    ) -> Result<CallToolResult, McpError> {
        let key = self.resolve_api_key(&ctx).ok();
        match self
            .gw2
            .get_achievement_category(
                key.as_deref(),
                &args.category,
                args.only_incomplete,
                args.only_mastery_points,
                args.include_bits,
                args.force_refresh,
            )
            .await
        {
            Ok(data) => Self::ok_json(data),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Search the user's GW2 achievement progress for one or more achievement name substrings or numeric IDs in a single call. Returns grouped matches per query with tiers, AP earned/remaining, repeatable counts/caps, prerequisites, rewards, and resolved collection bits.")]
    async fn search_achievements(
        &self,
        ctx: RequestContext<RoleServer>,
        Parameters(args): Parameters<SearchAchievementsArgs>,
    ) -> Result<CallToolResult, McpError> {
        let key = match self.resolve_api_key(&ctx) {
            Ok(k) => k,
            Err(e) => return Self::tool_err(e),
        };
        match self
            .gw2
            .search_achievements(&key, &args.queries, args.include_bits, args.force_refresh)
            .await
        {
            Ok(results) => Self::ok_json(serde_json::json!({
                "results": results,
            })),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Look up Guild Wars 2 item definitions by numeric item ID (live /v2/items) or name substring (from local SQLite item_cache). Returns rarity, level, type, description, chat link, and stats.")]
    async fn lookup_item(
        &self,
        Parameters(args): Parameters<LookupItemArgs>,
    ) -> Result<CallToolResult, McpError> {
        match self.gw2.lookup_items(&args.query, args.limit).await {
            Ok(items) => {
                let mut payload = serde_json::json!({
                    "query": args.query,
                    "items": items,
                });
                if items.is_empty() && args.query.trim().parse::<u64>().is_err() {
                    payload["hint"] = serde_json::json!(
                        "No items matched in local SQLite item_cache. Pass a numeric GW2 item ID to fetch directly from /v2/items, or run `guild-wars-2-mcp --sync-items=tradable` (or `--sync-items`) to populate the local catalog."
                    );
                }
                Self::ok_json(payload)
            }
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Get live Guild Wars 2 Trading Post buy order and sell listing prices for up to 200 item IDs or cached item names.")]
    async fn get_tp_prices(
        &self,
        Parameters(args): Parameters<TpPricesArgs>,
    ) -> Result<CallToolResult, McpError> {
        let (ids, unresolved) = match self
            .resolve_tp_item_ids(
                args.item_ids,
                &args.item_names,
                MAX_TP_PRICE_ITEMS,
                "get_tp_prices",
            )
            .await
        {
            Ok(res) => res,
            Err(e) => return Self::tool_err(e),
        };
        match self.gw2.get_tp_prices(&ids).await {
            Ok(prices) => {
                let mut payload = serde_json::json!({ "prices": prices });
                if !unresolved.is_empty() {
                    payload["unresolved_names"] = serde_json::json!(unresolved);
                }
                Self::ok_json(payload)
            }
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Get live Guild Wars 2 Trading Post order-book depth (buy and sell price ladders with quantities, listing counts, and cumulative depth) from /v2/commerce/listings for up to 25 item IDs or cached item names. Works without an API key.")]
    async fn get_tp_listings(
        &self,
        Parameters(args): Parameters<TpListingsArgs>,
    ) -> Result<CallToolResult, McpError> {
        let (ids, unresolved) = match self
            .resolve_tp_item_ids(
                args.item_ids,
                &args.item_names,
                MAX_TP_LISTING_ITEMS,
                "get_tp_listings",
            )
            .await
        {
            Ok(res) => res,
            Err(e) => return Self::tool_err(e),
        };
        match self.gw2.get_tp_listings(&ids, args.depth).await {
            Ok(listings) => {
                let mut payload = serde_json::json!({ "listings": listings });
                if !unresolved.is_empty() {
                    payload["unresolved_names"] = serde_json::json!(unresolved);
                }
                Self::ok_json(payload)
            }
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Get live Guild Wars 2 Gem/Gold exchange rates from /v2/commerce/exchange/coins and /v2/commerce/exchange/gems, with formatted gold output and 100/400/800 gem benchmarks. Works without an API key.")]
    async fn get_gem_exchange(
        &self,
        Parameters(args): Parameters<GemExchangeArgs>,
    ) -> Result<CallToolResult, McpError> {
        match self.gw2.get_gem_exchange(args.coins_copper, args.gems).await {
            Ok(data) => Self::ok_json(data),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Find crafting recipes that produce a given GW2 item (by numeric ID or cached item name), including resolved ingredient names and live Trading Post ingredient costs.")]
    async fn get_crafting_recipes(
        &self,
        Parameters(args): Parameters<CraftingRecipesArgs>,
    ) -> Result<CallToolResult, McpError> {
        let item_id = if let Ok(id) = args.item.trim().parse::<u64>() {
            id
        } else {
            match self.gw2.lookup_items(&args.item, 3).await {
                Ok(items) if !items.is_empty() => items[0].id,
                Ok(_) => {
                    return Self::tool_err(CoreError::NotFound(format!(
                        "Could not resolve item '{}' from local SQLite item_cache. Pass a numeric GW2 item ID or run `guild-wars-2-mcp --sync-items` to populate the local catalog.",
                        args.item
                    )));
                }
                Err(e) => return Self::tool_err(e),
            }
        };

        match self.gw2.get_recipes_for_output(item_id).await {
            Ok(recipes) => Self::ok_json(serde_json::json!({
                "output_item_id": item_id,
                "recipes": recipes,
            })),
            Err(e) => Self::tool_err(e),
        }
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for Gw2McpServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("guild-wars-2-mcp", env!("CARGO_PKG_VERSION")))
            .with_instructions(
                "Guild Wars 2 MCP server serving official Guild Wars 2 API v2 data only (api.guildwars2.com/v2) with local SQLite caching. Authenticated account endpoints are cached locally for 150s; pass `force_refresh: true` only when fresh post-action account state is needed. Does not access wiki.guildwars2.com; use web search for GW2 Wiki guides, container contents, vendor costs, NPCs, and Mystic Forge recipes.",
            )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use gw2_core::CacheStore;

    #[tokio::test]
    async fn test_mcp_tool_router_lists_all_tools() {
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let gw2 = Gw2Client::new(cache).unwrap();
        let server = Gw2McpServer::new(gw2, None);

        let tools = server.tool_router.list_all();
        assert_eq!(tools.len(), 22);
        let names: Vec<&str> = tools.iter().map(|t| t.name.as_ref()).collect();
        for expected in [
            "get_account_summary",
            "get_wallet",
            "search_owned_items",
            "list_characters",
            "get_character_details",
            "get_character_inventory",
            "get_wizards_vault",
            "get_daily_fractals",
            "get_daily_weekly_progress",
            "get_masteries",
            "get_mastery_point_sources",
            "get_legendary_armory",
            "get_trading_post_activity",
            "check_unlocks",
            "list_achievement_categories",
            "get_achievement_category",
            "search_achievements",
            "lookup_item",
            "get_tp_prices",
            "get_tp_listings",
            "get_gem_exchange",
            "get_crafting_recipes",
        ] {
            assert!(names.contains(&expected), "Missing MCP tool: {expected}");
        }
        assert!(!names.contains(&"search_wiki"));
        assert!(!names.contains(&"get_wiki_page"));
    }

    #[tokio::test]
    async fn test_server_info_states_official_api_only() {
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let gw2 = Gw2Client::new(cache).unwrap();
        let server = Gw2McpServer::new(gw2, None);

        let info = server.get_info();
        let instructions = info.instructions.expect("server instructions should be set");
        assert!(instructions.contains("api.guildwars2.com/v2"));
        assert!(instructions.contains("150s"));
        assert!(instructions.contains("force_refresh"));
        assert!(instructions.contains("Does not access wiki.guildwars2.com"));
    }

    #[tokio::test]
    async fn test_batch_tool_schemas_use_array_fields() {
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let gw2 = Gw2Client::new(cache).unwrap();
        let server = Gw2McpServer::new(gw2, None);

        let tools = server.tool_router.list_all();
        let schema_for = |name: &str| -> serde_json::Value {
            let tool = tools
                .iter()
                .find(|t| t.name.as_ref() == name)
                .unwrap_or_else(|| panic!("Missing tool {name}"));
            serde_json::to_value(&*tool.input_schema).unwrap()
        };

        // get_wallet: optional `filters: Vec<String>`, no singular `filter`
        let wallet_schema = schema_for("get_wallet");
        let wallet_props = wallet_schema["properties"].as_object().unwrap();
        assert_eq!(wallet_props["filters"]["type"], "array");
        assert!(!wallet_props.contains_key("filter"));
        let wallet_required = wallet_schema
            .get("required")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        assert!(!wallet_required.iter().any(|v| v == "filters"));

        // search_owned_items: required `queries: Vec<String>`, optional `locations: Vec<String>`, no singular `query`
        let owned_schema = schema_for("search_owned_items");
        let owned_props = owned_schema["properties"].as_object().unwrap();
        assert_eq!(owned_props["queries"]["type"], "array");
        assert_eq!(owned_props["locations"]["type"], "array");
        assert!(!owned_props.contains_key("query"));
        let owned_required = owned_schema["required"].as_array().unwrap();
        assert!(owned_required.iter().any(|v| v == "queries"));
        assert!(!owned_required.iter().any(|v| v == "locations"));

        // search_achievements: required `queries: Vec<String>`, optional `include_bits: bool`, no singular `query`
        let ach_schema = schema_for("search_achievements");
        let ach_props = ach_schema["properties"].as_object().unwrap();
        assert_eq!(ach_props["queries"]["type"], "array");
        assert_eq!(ach_props["include_bits"]["type"], "boolean");
        assert!(!ach_props.contains_key("query"));
        let ach_required = ach_schema["required"].as_array().unwrap();
        assert!(ach_required.iter().any(|v| v == "queries"));
        assert!(!ach_required.iter().any(|v| v == "include_bits"));

        // list_achievement_categories: all args optional
        let list_cat_schema = schema_for("list_achievement_categories");
        let list_cat_props = list_cat_schema["properties"].as_object().unwrap();
        assert!(list_cat_props.contains_key("group"));
        assert!(list_cat_props.contains_key("query"));
        let list_cat_required = list_cat_schema
            .get("required")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        assert!(list_cat_required.is_empty());

        // get_achievement_category: required `category`, optional `only_incomplete`, `only_mastery_points`, `include_bits`, `force_refresh`
        let get_cat_schema = schema_for("get_achievement_category");
        let get_cat_props = get_cat_schema["properties"].as_object().unwrap();
        assert_eq!(get_cat_props["category"]["type"], "string");
        assert_eq!(get_cat_props["only_incomplete"]["type"], "boolean");
        assert_eq!(get_cat_props["only_mastery_points"]["type"], "boolean");
        assert_eq!(get_cat_props["include_bits"]["type"], "boolean");
        assert_eq!(get_cat_props["force_refresh"]["type"], "boolean");
        let get_cat_required = get_cat_schema["required"].as_array().unwrap();
        assert_eq!(get_cat_required, &vec![serde_json::json!("category")]);

        // get_mastery_point_sources: required `region`, optional `only_incomplete`, `source_type`, `query`, `include_bits`, `force_refresh`
        let mp_src_schema = schema_for("get_mastery_point_sources");
        let mp_src_props = mp_src_schema["properties"].as_object().unwrap();
        assert_eq!(mp_src_props["region"]["type"], "string");
        assert_eq!(mp_src_props["only_incomplete"]["type"], "boolean");
        assert!(mp_src_props.contains_key("source_type"));
        assert!(mp_src_props.contains_key("query"));
        assert_eq!(mp_src_props["include_bits"]["type"], "boolean");
        assert_eq!(mp_src_props["force_refresh"]["type"], "boolean");
        let mp_src_required = mp_src_schema["required"].as_array().unwrap();
        assert_eq!(mp_src_required, &vec![serde_json::json!("region")]);

        // get_daily_weekly_progress: optional `categories: Vec<String>`
        let dw_schema = schema_for("get_daily_weekly_progress");
        let dw_props = dw_schema["properties"].as_object().unwrap();
        assert_eq!(dw_props["categories"]["type"], "array");
        let dw_required = dw_schema
            .get("required")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        assert!(dw_required.is_empty());

        // get_wizards_vault, get_daily_fractals, get_masteries, get_legendary_armory: all args optional
        for tool_name in [
            "get_wizards_vault",
            "get_daily_fractals",
            "get_masteries",
            "get_legendary_armory",
        ] {
            let schema = schema_for(tool_name);
            let required = schema
                .get("required")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            assert!(
                required.is_empty(),
                "{tool_name} should have no required arguments"
            );
        }
        let armory_props = schema_for("get_legendary_armory")["properties"]
            .as_object()
            .unwrap()
            .clone();
        assert!(armory_props.contains_key("category"));
        assert!(armory_props.contains_key("query"));
        assert_eq!(armory_props["force_refresh"]["type"], "boolean");

        let char_details_props = schema_for("get_character_details")["properties"]
            .as_object()
            .unwrap()
            .clone();
        assert_eq!(char_details_props["include_tabs"]["type"], "boolean");
        let wv_props = schema_for("get_wizards_vault")["properties"]
            .as_object()
            .unwrap()
            .clone();
        assert_eq!(wv_props["include_listings"]["type"], "boolean");
        assert_eq!(wv_props["only_available"]["type"], "boolean");
        assert!(wv_props.contains_key("listing_type"));

        // get_trading_post_activity: optional include_history, history_limit, history_page, force_refresh
        let tp_act_schema = schema_for("get_trading_post_activity");
        let tp_act_props = tp_act_schema["properties"].as_object().unwrap();
        assert_eq!(tp_act_props["include_history"]["type"], "boolean");
        assert!(tp_act_props.contains_key("history_limit"));
        assert!(tp_act_props.contains_key("history_page"));
        assert_eq!(tp_act_props["force_refresh"]["type"], "boolean");
        let tp_act_required = tp_act_schema
            .get("required")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        assert!(tp_act_required.is_empty());

        // get_gem_exchange: all args optional
        let gem_schema = schema_for("get_gem_exchange");
        let gem_props = gem_schema["properties"].as_object().unwrap();
        assert!(gem_props.contains_key("coins_copper"));
        assert!(gem_props.contains_key("gems"));
        let gem_required = gem_schema
            .get("required")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        assert!(gem_required.is_empty());

        // get_tp_listings: optional item_ids, item_names, depth
        let listings_schema = schema_for("get_tp_listings");
        let listings_props = listings_schema["properties"].as_object().unwrap();
        assert_eq!(listings_props["item_ids"]["type"], "array");
        assert_eq!(listings_props["item_names"]["type"], "array");
        assert!(listings_props.contains_key("depth"));
        let listings_required = listings_schema
            .get("required")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        assert!(listings_required.is_empty());
    }

    #[test]
    fn test_batch_args_deserialization() {
        let default_wallet: WalletArgs = serde_json::from_str("{}").unwrap();
        assert!(default_wallet.filters.is_empty());
        assert!(!default_wallet.force_refresh);

        let filtered_wallet: WalletArgs = serde_json::from_str(
            r#"{"filters":["coin","karma"],"force_refresh":true}"#,
        )
        .unwrap();
        assert_eq!(filtered_wallet.filters, vec!["coin", "karma"]);
        assert!(filtered_wallet.force_refresh);

        let owned: SearchOwnedItemsArgs =
            serde_json::from_str(r#"{"queries":["ectoplasm","19976"]}"#).unwrap();
        assert_eq!(owned.queries, vec!["ectoplasm", "19976"]);
        assert!(owned.locations.is_empty());
        assert!(owned.include_characters);
        assert!(!owned.force_refresh);

        let owned_null_locs: SearchOwnedItemsArgs =
            serde_json::from_str(r#"{"queries":["19721"],"locations":null}"#).unwrap();
        assert!(owned_null_locs.locations.is_empty());

        let owned_filtered: SearchOwnedItemsArgs = serde_json::from_str(
            r#"{"queries":["19721"],"locations":["bank","materials","character:Gunnar Ironbrew"],"include_characters":false}"#,
        )
        .unwrap();
        assert_eq!(
            owned_filtered.locations,
            vec!["bank", "materials", "character:Gunnar Ironbrew"]
        );
        assert!(!owned_filtered.include_characters);

        let achs: SearchAchievementsArgs =
            serde_json::from_str(r#"{"queries":["123","fractal"],"force_refresh":true}"#).unwrap();
        assert_eq!(achs.queries, vec!["123", "fractal"]);
        assert!(achs.include_bits);
        assert!(achs.force_refresh);

        let achs_null_bits: SearchAchievementsArgs =
            serde_json::from_str(r#"{"queries":["123"],"include_bits":null}"#).unwrap();
        assert!(achs_null_bits.include_bits);

        let achs_no_bits: SearchAchievementsArgs =
            serde_json::from_str(r#"{"queries":["123"],"include_bits":false}"#).unwrap();
        assert!(!achs_no_bits.include_bits);

        let list_cats_default: ListAchievementCategoriesArgs =
            serde_json::from_str("{}").unwrap();
        assert!(list_cats_default.group.is_none());
        assert!(list_cats_default.query.is_none());

        let get_cat_default: AchievementCategoryArgs =
            serde_json::from_str(r#"{"category":"Wintersday Traditions"}"#).unwrap();
        assert_eq!(get_cat_default.category, "Wintersday Traditions");
        assert!(!get_cat_default.only_incomplete);
        assert!(!get_cat_default.only_mastery_points);
        assert!(get_cat_default.include_bits);
        assert!(!get_cat_default.force_refresh);

        let get_cat_nulls: AchievementCategoryArgs = serde_json::from_str(
            r#"{"category":"98","only_incomplete":null,"only_mastery_points":null,"include_bits":null,"force_refresh":null}"#,
        )
        .unwrap();
        assert!(!get_cat_nulls.only_incomplete);
        assert!(!get_cat_nulls.only_mastery_points);
        assert!(get_cat_nulls.include_bits);
        assert!(!get_cat_nulls.force_refresh);

        let mp_src_default: MasteryPointSourcesArgs =
            serde_json::from_str(r#"{"region":"Path of Fire"}"#).unwrap();
        assert_eq!(mp_src_default.region, "Path of Fire");
        assert!(mp_src_default.only_incomplete);
        assert!(mp_src_default.source_type.is_none());
        assert!(mp_src_default.query.is_none());
        assert!(!mp_src_default.include_bits);
        assert!(!mp_src_default.force_refresh);

        let mp_src_nulls: MasteryPointSourcesArgs = serde_json::from_str(
            r#"{"region":"Desert","only_incomplete":null,"source_type":"insights","query":"Crystal Oasis","include_bits":null,"force_refresh":null}"#,
        )
        .unwrap();
        assert!(mp_src_nulls.only_incomplete);
        assert_eq!(mp_src_nulls.source_type.as_deref(), Some("insights"));
        assert_eq!(mp_src_nulls.query.as_deref(), Some("Crystal Oasis"));
        assert!(!mp_src_nulls.include_bits);
        assert!(!mp_src_nulls.force_refresh);

        let default_refresh: RefreshArgs = serde_json::from_str("{}").unwrap();
        assert!(!default_refresh.force_refresh);
        let null_refresh: RefreshArgs =
            serde_json::from_str(r#"{"force_refresh":null}"#).unwrap();
        assert!(!null_refresh.force_refresh);
        let enabled_refresh: RefreshArgs =
            serde_json::from_str(r#"{"force_refresh":true}"#).unwrap();
        assert!(enabled_refresh.force_refresh);

        let details: CharacterDetailsArgs =
            serde_json::from_str(r#"{"character_name":"Gunnar Ironbrew","force_refresh":null}"#)
                .unwrap();
        assert_eq!(details.character_name, "Gunnar Ironbrew");
        assert!(details.include_tabs);
        assert!(!details.force_refresh);

        let details_no_tabs: CharacterDetailsArgs = serde_json::from_str(
            r#"{"character_name":"Gunnar Ironbrew","include_tabs":false,"force_refresh":true}"#,
        )
        .unwrap();
        assert!(!details_no_tabs.include_tabs);
        assert!(details_no_tabs.force_refresh);

        let details_null_tabs: CharacterDetailsArgs = serde_json::from_str(
            r#"{"character_name":"Gunnar Ironbrew","include_tabs":null}"#,
        )
        .unwrap();
        assert!(details_null_tabs.include_tabs);

        let armory_default: LegendaryArmoryArgs = serde_json::from_str("{}").unwrap();
        assert!(armory_default.category.is_none());
        assert!(armory_default.query.is_none());
        assert!(!armory_default.force_refresh);

        let armory_filtered: LegendaryArmoryArgs = serde_json::from_str(
            r#"{"category":"Weapon","query":"Bolt","force_refresh":null}"#,
        )
        .unwrap();
        assert_eq!(armory_filtered.category.as_deref(), Some("Weapon"));
        assert_eq!(armory_filtered.query.as_deref(), Some("Bolt"));
        assert!(!armory_filtered.force_refresh);

        let inv: CharacterInventoryArgs =
            serde_json::from_str(r#"{"character_name":"Gunnar Ironbrew","force_refresh":true}"#)
                .unwrap();
        assert!(inv.include_tp_prices);
        assert!(inv.force_refresh);

        let unlocks: CheckUnlocksArgs =
            serde_json::from_str(r#"{"category":"dyes","force_refresh":null}"#).unwrap();
        assert_eq!(unlocks.category, "dyes");
        assert!(!unlocks.force_refresh);

        let wv_default: WizardsVaultArgs = serde_json::from_str("{}").unwrap();
        assert!(!wv_default.include_listings);
        assert!(wv_default.listing_type.is_none());
        assert!(!wv_default.only_available);
        assert!(!wv_default.force_refresh);

        let wv_nulls: WizardsVaultArgs = serde_json::from_str(
            r#"{"include_listings":null,"only_available":null,"force_refresh":null,"listing_type":"Featured"}"#,
        )
        .unwrap();
        assert!(!wv_nulls.include_listings);
        assert_eq!(wv_nulls.listing_type.as_deref(), Some("Featured"));
        assert!(!wv_nulls.only_available);
        assert!(!wv_nulls.force_refresh);

        let dw_args: DailyWeeklyProgressArgs = serde_json::from_str(
            r#"{"categories":["worldbosses","raids"],"force_refresh":true}"#,
        )
        .unwrap();
        assert_eq!(dw_args.categories, vec!["worldbosses", "raids"]);
        assert!(dw_args.force_refresh);

        let dw_nulls: DailyWeeklyProgressArgs =
            serde_json::from_str(r#"{"categories":null,"force_refresh":null}"#).unwrap();
        assert!(dw_nulls.categories.is_empty());
        assert!(!dw_nulls.force_refresh);

        let mastery_args: MasteriesArgs = serde_json::from_str(
            r#"{"region":"Maguuma","query":"gliding","force_refresh":null}"#,
        )
        .unwrap();
        assert_eq!(mastery_args.region.as_deref(), Some("Maguuma"));
        assert_eq!(mastery_args.query.as_deref(), Some("gliding"));
        assert!(!mastery_args.force_refresh);

        let tp_act_default: TradingPostActivityArgs = serde_json::from_str("{}").unwrap();
        assert!(!tp_act_default.include_history);
        assert!(tp_act_default.history_limit.is_none());
        assert!(tp_act_default.history_page.is_none());
        assert!(!tp_act_default.force_refresh);

        let tp_act_nulls: TradingPostActivityArgs = serde_json::from_str(
            r#"{"include_history":null,"history_limit":null,"history_page":null,"force_refresh":null}"#,
        )
        .unwrap();
        assert!(!tp_act_nulls.include_history);
        assert!(tp_act_nulls.history_limit.is_none());
        assert!(tp_act_nulls.history_page.is_none());
        assert!(!tp_act_nulls.force_refresh);

        let tp_act_hist: TradingPostActivityArgs = serde_json::from_str(
            r#"{"include_history":true,"history_limit":50,"history_page":1,"force_refresh":true}"#,
        )
        .unwrap();
        assert!(tp_act_hist.include_history);
        assert_eq!(tp_act_hist.history_limit, Some(50));
        assert_eq!(tp_act_hist.history_page, Some(1));
        assert!(tp_act_hist.force_refresh);

        let gem_default: GemExchangeArgs = serde_json::from_str("{}").unwrap();
        assert!(gem_default.coins_copper.is_none());
        assert!(gem_default.gems.is_none());

        let gem_nulls: GemExchangeArgs =
            serde_json::from_str(r#"{"coins_copper":null,"gems":null}"#).unwrap();
        assert!(gem_nulls.coins_copper.is_none());
        assert!(gem_nulls.gems.is_none());

        let gem_custom: GemExchangeArgs =
            serde_json::from_str(r#"{"coins_copper":2000000,"gems":400}"#).unwrap();
        assert_eq!(gem_custom.coins_copper, Some(2_000_000));
        assert_eq!(gem_custom.gems, Some(400));

        let listings_default: TpListingsArgs =
            serde_json::from_str(r#"{"item_ids":[19721]}"#).unwrap();
        assert_eq!(listings_default.item_ids, vec![19721]);
        assert!(listings_default.item_names.is_empty());
        assert_eq!(listings_default.depth, 10);

        let listings_nulls: TpListingsArgs = serde_json::from_str(
            r#"{"item_ids":null,"item_names":null,"depth":null}"#,
        )
        .unwrap();
        assert!(listings_nulls.item_ids.is_empty());
        assert!(listings_nulls.item_names.is_empty());
        assert_eq!(listings_nulls.depth, 10);
    }

    #[tokio::test]
    async fn test_authenticated_tools_expose_optional_force_refresh() {
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let gw2 = Gw2Client::new(cache).unwrap();
        let server = Gw2McpServer::new(gw2, None);

        let tools = server.tool_router.list_all();
        let schema_for = |name: &str| -> serde_json::Value {
            let tool = tools
                .iter()
                .find(|t| t.name.as_ref() == name)
                .unwrap_or_else(|| panic!("Missing tool {name}"));
            serde_json::to_value(&*tool.input_schema).unwrap()
        };

        for auth_tool in [
            "get_account_summary",
            "get_wallet",
            "search_owned_items",
            "list_characters",
            "get_character_details",
            "get_character_inventory",
            "get_wizards_vault",
            "get_daily_fractals",
            "get_daily_weekly_progress",
            "get_masteries",
            "get_mastery_point_sources",
            "get_legendary_armory",
            "get_trading_post_activity",
            "check_unlocks",
            "get_achievement_category",
            "search_achievements",
        ] {
            let schema = schema_for(auth_tool);
            let props = schema["properties"].as_object().unwrap();
            assert_eq!(
                props["force_refresh"]["type"], "boolean",
                "{auth_tool} should expose boolean force_refresh"
            );
            let required = schema
                .get("required")
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            assert!(
                !required.iter().any(|v| v == "force_refresh"),
                "force_refresh must be optional on {auth_tool}"
            );
        }

        for public_tool in [
            "list_achievement_categories",
            "lookup_item",
            "get_tp_prices",
            "get_tp_listings",
            "get_gem_exchange",
            "get_crafting_recipes",
        ] {
            let schema = schema_for(public_tool);
            let props = schema["properties"].as_object().unwrap();
            assert!(
                !props.contains_key("force_refresh"),
                "Public tool {public_tool} should not expose account force_refresh"
            );
        }
    }

    #[tokio::test]
    async fn test_check_unlocks_schema_mentions_novelties() {
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let gw2 = Gw2Client::new(cache).unwrap();
        let server = Gw2McpServer::new(gw2, None);

        let tools = server.tool_router.list_all();
        let tool = tools
            .iter()
            .find(|t| t.name.as_ref() == "check_unlocks")
            .expect("check_unlocks tool must exist");
        let desc = tool.description.as_deref().unwrap_or_default();
        assert!(
            desc.contains("novelties"),
            "check_unlocks description should mention novelties: {desc}"
        );

        let schema = serde_json::to_value(&*tool.input_schema).unwrap();
        let props = schema["properties"].as_object().unwrap();
        assert!(
            props["category"]["description"]
                .as_str()
                .unwrap_or_default()
                .contains("novelties"),
            "category description should list novelties"
        );
        assert!(
            props["query"]["description"]
                .as_str()
                .unwrap_or_default()
                .contains("novelties"),
            "query description should document novelties filtering"
        );

        let args: CheckUnlocksArgs = serde_json::from_str(
            r#"{"category":"novelties","query":"choya","force_refresh":null}"#,
        )
        .unwrap();
        assert_eq!(args.category, "novelties");
        assert_eq!(args.query.as_deref(), Some("choya"));
        assert!(!args.force_refresh);

        let args_null_query: CheckUnlocksArgs = serde_json::from_str(
            r#"{"category":"novelties","query":null,"force_refresh":null}"#,
        )
        .unwrap();
        assert_eq!(args_null_query.category, "novelties");
        assert!(args_null_query.query.is_none());
        assert!(!args_null_query.force_refresh);
    }

    #[tokio::test]
    async fn test_resolve_tp_item_ids_bounds_numeric_fast_path_and_unresolved() {
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        cache
            .put_items(&[gw2_core::gw2::ItemInfo {
                id: 19721,
                name: "Glob of Ectoplasm".into(),
                description: None,
                item_type: "CraftingMaterial".into(),
                rarity: "Exotic".into(),
                level: 0,
                vendor_value: 20,
                chat_link: None,
                flags: vec![],
                default_skin: None,
                details: None,
            }])
            .await
            .unwrap();

        let gw2 = Gw2Client::new(cache).unwrap();
        let server = Gw2McpServer::new(gw2, None);

        // 1. Mix of item_ids, numeric string in item_names, cached name, and unmatched name
        let (ids, unresolved) = server
            .resolve_tp_item_ids(
                vec![19721],
                &[
                    "19976".into(),
                    "Glob of Ectoplasm".into(),
                    "NotInCache".into(),
                    "  ".into(),
                ],
                MAX_TP_LISTING_ITEMS,
                "get_tp_listings",
            )
            .await
            .unwrap();
        assert_eq!(ids, vec![19721, 19976]);
        assert_eq!(unresolved, vec!["NotInCache"]);

        // 2. Too many item_names rejected before lookup
        let many_names: Vec<String> = (1..=30).map(|i| i.to_string()).collect();
        let err = server
            .resolve_tp_item_ids(vec![], &many_names, MAX_TP_LISTING_ITEMS, "get_tp_listings")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Too many item_names"));

        // 3. Too many item_ids rejected
        let many_ids: Vec<u64> = (1..=30).collect();
        let err = server
            .resolve_tp_item_ids(many_ids, &[], MAX_TP_LISTING_ITEMS, "get_tp_listings")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Too many item_ids"));

        // 4. Combined unique IDs exceeding max_items rejected
        let ids_20: Vec<u64> = (1..=20).collect();
        let names_10: Vec<String> = (21..=30).map(|i| i.to_string()).collect();
        let err = server
            .resolve_tp_item_ids(ids_20, &names_10, MAX_TP_LISTING_ITEMS, "get_tp_listings")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Too many items requested"));

        // 5. All-unresolved returns NotFound
        let err = server
            .resolve_tp_item_ids(
                vec![],
                &["DefinitelyNotCached".into()],
                MAX_TP_LISTING_ITEMS,
                "get_tp_listings",
            )
            .await
            .unwrap_err();
        assert!(matches!(err, CoreError::NotFound(_)));
    }
}
