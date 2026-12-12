use gw2_core::{CoreError, Gw2Client, WikiClient};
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

#[derive(Clone)]
pub struct Gw2McpServer {
    gw2: Gw2Client,
    wiki: WikiClient,
    default_api_key: Option<String>,
    tool_router: ToolRouter<Self>,
}

// === Tool Parameter Schemas ===

#[derive(Debug, Deserialize, JsonSchema)]
pub struct WalletArgs {
    /// Optional substring to filter currency names (e.g. "gold", "karma", "laurel", "astral"). Leave empty for all non-zero currencies.
    #[serde(default)]
    pub filter: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct SearchOwnedItemsArgs {
    /// Item name substring (e.g. "ectoplasm", "mystic coin") or numeric GW2 item ID.
    pub query: String,
    /// Whether to also scan every character's bags (default: true). Requires 'characters' permission.
    #[serde(default = "default_true")]
    pub include_characters: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct CharacterDetailsArgs {
    /// Exact character name (call list_characters first if unsure).
    pub character_name: String,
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
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct CheckUnlocksArgs {
    /// Unlock category: "mounts", "dyes", "minis", "gliders", "titles", "outfits", or "skins".
    pub category: String,
    /// Optional name substring to check specific unlocks (e.g. "shadow abyss" for dyes).
    #[serde(default)]
    pub query: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct SearchAchievementsArgs {
    /// Achievement name substring or numeric achievement ID.
    pub query: String,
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

#[derive(Debug, Deserialize, JsonSchema)]
pub struct TpPricesArgs {
    /// List of numeric GW2 item IDs (e.g. [19721, 19976]). You can also supply item_names instead.
    #[serde(default)]
    pub item_ids: Vec<u64>,
    /// Optional item names to resolve to IDs automatically before checking Trading Post prices.
    #[serde(default)]
    pub item_names: Vec<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct CraftingRecipesArgs {
    /// Numeric GW2 item ID OR item name of the crafted output item.
    pub item: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct WikiSearchArgs {
    /// Search terms for the Guild Wars 2 Wiki (e.g. "Skyscale collection", "Dragonfall meta").
    pub query: String,
    /// Maximum number of results (1-15, default 6).
    #[serde(default = "default_limit_6")]
    pub limit: usize,
}

fn default_limit_6() -> usize {
    6
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct WikiPageArgs {
    /// Exact or approximate GW2 Wiki page title (redirects are followed automatically).
    pub title: String,
    /// Optional section heading to extract (e.g. "Acquisition", "Walkthrough", "Notes").
    #[serde(default)]
    pub section: Option<String>,
    /// Maximum character length of returned text (500-20000, default 8000).
    #[serde(default = "default_max_chars")]
    pub max_chars: usize,
}

fn default_max_chars() -> usize {
    8000
}

// === Helpers ===

impl Gw2McpServer {
    pub fn new(gw2: Gw2Client, wiki: WikiClient, default_api_key: Option<String>) -> Self {
        Self {
            gw2,
            wiki,
            default_api_key,
            tool_router: Self::tool_router(),
        }
    }

    /// Extract the user's GW2 API key from HTTP request headers (Streamable HTTP) or fallback env (stdio).
    fn resolve_api_key(&self, ctx: &RequestContext<RoleServer>) -> Result<String, CoreError> {
        if let Some(parts) = ctx.extensions.get::<http::request::Parts>() {
            if let Some(val) = parts
                .headers
                .get(GW2_API_KEY_HEADER)
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return Ok(val.to_string());
            }
        }
        if let Some(ref fallback) = self.default_api_key {
            if !fallback.trim().is_empty() {
                return Ok(fallback.clone());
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
}

#[tool_router]
impl Gw2McpServer {
    #[tool(description = "Get the user's Guild Wars 2 account overview: account name, expansions owned, fractal level, WvW rank, playtime, and active GW2 API key permissions.")]
    async fn get_account_summary(
        &self,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, McpError> {
        let key = match self.resolve_api_key(&ctx) {
            Ok(k) => k,
            Err(e) => return Self::tool_err(e),
        };
        match self.gw2.get_account_summary(&key).await {
            Ok(data) => Self::ok_json(data),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Get the user's GW2 wallet currencies (gold, karma, laurels, astral acclaim, spirit shards, map currencies, etc.), with optional name filter.")]
    async fn get_wallet(
        &self,
        ctx: RequestContext<RoleServer>,
        Parameters(args): Parameters<WalletArgs>,
    ) -> Result<CallToolResult, McpError> {
        let key = match self.resolve_api_key(&ctx) {
            Ok(k) => k,
            Err(e) => return Self::tool_err(e),
        };
        match self.gw2.get_wallet(&key, args.filter.as_deref()).await {
            Ok(data) => Self::ok_json(serde_json::json!({ "currencies": data })),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Search the user's bank, material storage, shared inventory, and character bags for items matching a name or item ID. Returns exact counts and locations.")]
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
            .search_owned_items(&key, &args.query, args.include_characters)
            .await
        {
            Ok(matches) => Self::ok_json(serde_json::json!({
                "query": args.query,
                "match_count": matches.len(),
                "matches": matches,
            })),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "List all characters on the user's GW2 account with profession, race, level, playtime, and crafting disciplines.")]
    async fn list_characters(
        &self,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, McpError> {
        let key = match self.resolve_api_key(&ctx) {
            Ok(k) => k,
            Err(e) => return Self::tool_err(e),
        };
        match self.gw2.list_characters(&key).await {
            Ok(chars) => Self::ok_json(serde_json::json!({ "characters": chars })),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Get detailed information for a specific GW2 character including equipped gear, upgrades, infusions, selected stats, and crafting levels.")]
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
            .get_character_details(&key, &args.character_name)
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
            )
            .await
        {
            Ok(data) => Self::ok_json(data),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Get the user's current Wizard's Vault daily, weekly, and special objectives along with progress and Astral Acclaim rewards.")]
    async fn get_wizards_vault(
        &self,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, McpError> {
        let key = match self.resolve_api_key(&ctx) {
            Ok(k) => k,
            Err(e) => return Self::tool_err(e),
        };
        match self.gw2.get_wizards_vault(&key).await {
            Ok(data) => Self::ok_json(data),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Get the user's active Trading Post buy orders, sell listings, and delivery box gold/items waiting for pickup.")]
    async fn get_trading_post_activity(
        &self,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, McpError> {
        let key = match self.resolve_api_key(&ctx) {
            Ok(k) => k,
            Err(e) => return Self::tool_err(e),
        };
        match self.gw2.get_trading_post_activity(&key).await {
            Ok(data) => Self::ok_json(data),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Check account unlocks (mounts, dyes, minis, gliders, titles, outfits, skins) optionally filtered by name.")]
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
            .check_unlocks(&key, &args.category, args.query.as_deref())
            .await
        {
            Ok(data) => Self::ok_json(data),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Search the user's GW2 achievement progress by achievement name substring or numeric ID.")]
    async fn search_achievements(
        &self,
        ctx: RequestContext<RoleServer>,
        Parameters(args): Parameters<SearchAchievementsArgs>,
    ) -> Result<CallToolResult, McpError> {
        let key = match self.resolve_api_key(&ctx) {
            Ok(k) => k,
            Err(e) => return Self::tool_err(e),
        };
        match self.gw2.search_achievements(&key, &args.query).await {
            Ok(results) => Self::ok_json(serde_json::json!({
                "query": args.query,
                "results": results,
            })),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Look up Guild Wars 2 item definitions by name or numeric item ID (rarity, level, type, description, chat link, stats).")]
    async fn lookup_item(
        &self,
        Parameters(args): Parameters<LookupItemArgs>,
    ) -> Result<CallToolResult, McpError> {
        match self
            .gw2
            .lookup_items(&self.wiki, &args.query, args.limit)
            .await
        {
            Ok(items) => Self::ok_json(serde_json::json!({
                "query": args.query,
                "items": items,
            })),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Get live Guild Wars 2 Trading Post buy order and sell listing prices for one or more item IDs or item names.")]
    async fn get_tp_prices(
        &self,
        Parameters(args): Parameters<TpPricesArgs>,
    ) -> Result<CallToolResult, McpError> {
        let mut ids = args.item_ids;
        for name in &args.item_names {
            if let Ok(found) = self.gw2.lookup_items(&self.wiki, name, 3).await {
                if let Some(first) = found.first() {
                    ids.push(first.id);
                }
            }
        }
        if ids.is_empty() {
            return Self::tool_err(CoreError::NotFound(
                "No matching items found to check Trading Post prices.".into(),
            ));
        }
        match self.gw2.get_tp_prices(&ids).await {
            Ok(prices) => Self::ok_json(serde_json::json!({ "prices": prices })),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Find crafting recipes that produce a given GW2 item (by name or ID), including resolved ingredient names and live Trading Post ingredient costs.")]
    async fn get_crafting_recipes(
        &self,
        Parameters(args): Parameters<CraftingRecipesArgs>,
    ) -> Result<CallToolResult, McpError> {
        let item_id = if let Ok(id) = args.item.trim().parse::<u64>() {
            id
        } else {
            match self.gw2.lookup_items(&self.wiki, &args.item, 3).await {
                Ok(items) if !items.is_empty() => items[0].id,
                Ok(_) => {
                    return Self::tool_err(CoreError::NotFound(format!(
                        "Could not resolve item '{}'. Try search_wiki or lookup_item first.",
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

    #[tool(description = "Search the official Guild Wars 2 Wiki (wiki.guildwars2.com) for guides, quests, achievements, events, items, builds, or lore.")]
    async fn search_wiki(
        &self,
        Parameters(args): Parameters<WikiSearchArgs>,
    ) -> Result<CallToolResult, McpError> {
        match self.wiki.search(&args.query, args.limit).await {
            Ok(results) => Self::ok_json(serde_json::json!({
                "query": args.query,
                "results": results,
            })),
            Err(e) => Self::tool_err(e),
        }
    }

    #[tool(description = "Read a Guild Wars 2 Wiki page's plain text and list of sections. Optionally specify a section name (e.g. 'Acquisition', 'Walkthrough') to focus on.")]
    async fn get_wiki_page(
        &self,
        Parameters(args): Parameters<WikiPageArgs>,
    ) -> Result<CallToolResult, McpError> {
        match self
            .wiki
            .get_page(&args.title, args.section.as_deref(), args.max_chars)
            .await
        {
            Ok(page) => Self::ok_json(serde_json::to_value(page).unwrap_or_default()),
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
                "Guild Wars 2 MCP server providing live account data (GW2 API v2) and GW2 Wiki lookups.",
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
        let gw2 = Gw2Client::new(cache.clone()).unwrap();
        let wiki = WikiClient::new(cache).unwrap();
        let server = Gw2McpServer::new(gw2, wiki, None);

        let tools = server.tool_router.list_all();
        assert_eq!(tools.len(), 15);
        let names: Vec<&str> = tools.iter().map(|t| t.name.as_ref()).collect();
        for expected in [
            "get_account_summary",
            "get_wallet",
            "search_owned_items",
            "list_characters",
            "get_character_details",
            "get_character_inventory",
            "get_wizards_vault",
            "get_trading_post_activity",
            "check_unlocks",
            "search_achievements",
            "lookup_item",
            "get_tp_prices",
            "get_crafting_recipes",
            "search_wiki",
            "get_wiki_page",
        ] {
            assert!(names.contains(&expected), "Missing MCP tool: {expected}");
        }
    }
}
