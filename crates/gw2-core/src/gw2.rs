use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

use crate::cache::CacheStore;
use crate::error::{CoreError, Result};
use crate::format::{format_coins, format_playtime};

const GW2_API_BASE: &str = "https://api.guildwars2.com/v2";
const TOKENINFO_TTL_SECS: i64 = 120;
const CURRENCIES_TTL_SECS: i64 = 24 * 3600;
const TP_PRICE_TTL_SECS: i64 = 180;
const RECIPE_TTL_SECS: i64 = 24 * 3600;
const STATIC_DEF_TTL_SECS: i64 = 24 * 3600;
const SYNC_BATCH_SIZE: usize = 200;
const SYNC_BATCH_DELAY: Duration = Duration::from_millis(250);
const SYNC_RETRY_DELAY: Duration = Duration::from_secs(5);
const SYNC_MAX_CONSECUTIVE_FAILURES: usize = 5;

/// Scope of items to synchronize into the local SQLite `item_cache`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ItemSyncScope {
    /// Sync every item ID listed by `/v2/items`.
    All,
    /// Sync only tradable item IDs listed by `/v2/commerce/prices`.
    Tradable,
}

impl ItemSyncScope {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Tradable => "tradable",
        }
    }

    fn id_endpoint(self) -> &'static str {
        match self {
            Self::All => "/items",
            Self::Tradable => "/commerce/prices",
        }
    }
}

/// Summary returned by [`Gw2Client::sync_items`].
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ItemSyncReport {
    pub scope: String,
    pub total_remote_ids: usize,
    pub already_cached: usize,
    pub fetched: usize,
    pub failed_batches: usize,
    pub interrupted: bool,
}

/// Simple token-bucket rate limiter staying safely under ArenaNet's 300 req/min limit.
struct RateLimiter {
    tokens: f64,
    capacity: f64,
    refill_per_sec: f64,
    last_refill: Instant,
}

impl RateLimiter {
    fn new(capacity: f64, refill_per_sec: f64) -> Self {
        Self {
            tokens: capacity,
            capacity,
            refill_per_sec,
            last_refill: Instant::now(),
        }
    }

    fn take_wait(&mut self) -> Option<Duration> {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last_refill).as_secs_f64();
        self.tokens = (self.tokens + elapsed * self.refill_per_sec).min(self.capacity);
        self.last_refill = now;

        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            None
        } else {
            let needed = (1.0 - self.tokens) / self.refill_per_sec;
            self.tokens = 0.0;
            Some(Duration::from_secs_f64(needed))
        }
    }
}

#[derive(Clone)]
pub struct Gw2Client {
    http: Client,
    cache: CacheStore,
    limiter: Arc<Mutex<RateLimiter>>,
    base_url: String,
}

// === Official GW2 API Models ===

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenInfo {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub permissions: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountInfo {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub age: u64,
    #[serde(default)]
    pub world: u64,
    #[serde(default)]
    pub guilds: Vec<String>,
    #[serde(default)]
    pub created: String,
    #[serde(default)]
    pub access: Vec<String>,
    #[serde(default)]
    pub commander: bool,
    #[serde(default)]
    pub fractal_level: u32,
    #[serde(default)]
    pub daily_ap: u32,
    #[serde(default)]
    pub monthly_ap: u32,
    #[serde(default)]
    pub wvw_rank: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CurrencyInfo {
    pub id: u64,
    pub name: String,
    #[serde(default)]
    pub description: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalletEntry {
    pub id: u64,
    pub value: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ItemInfo {
    pub id: u64,
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(rename = "type", default)]
    pub item_type: String,
    #[serde(default)]
    pub rarity: String,
    #[serde(default)]
    pub level: u32,
    #[serde(default)]
    pub vendor_value: u64,
    #[serde(default)]
    pub chat_link: Option<String>,
    #[serde(default)]
    pub flags: Vec<String>,
    #[serde(default)]
    pub details: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PriceSide {
    pub quantity: u64,
    pub unit_price: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TpPrice {
    pub id: u64,
    #[serde(default)]
    pub whitelisted: bool,
    pub buys: PriceSide,
    pub sells: PriceSide,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecipeIngredient {
    pub item_id: u64,
    pub count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecipeInfo {
    pub id: u64,
    #[serde(rename = "type", default)]
    pub recipe_type: String,
    pub output_item_id: u64,
    pub output_item_count: u64,
    #[serde(default)]
    pub min_rating: u32,
    #[serde(default)]
    pub disciplines: Vec<String>,
    #[serde(default)]
    pub flags: Vec<String>,
    #[serde(default)]
    pub ingredients: Vec<RecipeIngredient>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MaterialEntry {
    pub id: u64,
    pub category: u64,
    pub count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InventorySlot {
    pub id: u64,
    #[serde(default = "default_one")]
    pub count: u64,
    #[serde(default)]
    pub binding: Option<String>,
}

fn default_one() -> u64 {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CharacterBag {
    pub id: u64,
    pub size: u32,
    #[serde(default)]
    pub inventory: Vec<Option<InventorySlot>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CharacterCrafting {
    pub discipline: String,
    pub rating: u32,
    #[serde(default)]
    pub active: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CharacterEquipment {
    pub id: u64,
    pub slot: String,
    #[serde(default)]
    pub upgrades: Vec<u64>,
    #[serde(default)]
    pub infusions: Vec<u64>,
    #[serde(default)]
    pub stats: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CharacterFull {
    pub name: String,
    pub race: String,
    pub gender: String,
    pub profession: String,
    pub level: u32,
    #[serde(default)]
    pub age: u64,
    #[serde(default)]
    pub created: String,
    #[serde(default)]
    pub deaths: u64,
    #[serde(default)]
    pub crafting: Vec<CharacterCrafting>,
    #[serde(default)]
    pub equipment: Vec<CharacterEquipment>,
    #[serde(default)]
    pub bags: Vec<Option<CharacterBag>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WizardsVaultObjective {
    pub id: u64,
    pub title: String,
    #[serde(default)]
    pub track: String,
    #[serde(default)]
    pub acclaim: u32,
    #[serde(default)]
    pub progress_current: u32,
    #[serde(default)]
    pub progress_complete: u32,
    #[serde(default)]
    pub claimed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WizardsVaultListing {
    #[serde(default)]
    pub meta_progress_current: u32,
    #[serde(default)]
    pub meta_progress_complete: u32,
    #[serde(default)]
    pub meta_reward_astral: u32,
    #[serde(default)]
    pub meta_reward_claimed: bool,
    #[serde(default)]
    pub objectives: Vec<WizardsVaultObjective>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommerceTransaction {
    pub id: u64,
    pub item_id: u64,
    pub price: u64,
    pub quantity: u64,
    pub created: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommerceDeliveryItem {
    pub id: u64,
    pub count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommerceDelivery {
    #[serde(default)]
    pub coins: u64,
    #[serde(default)]
    pub items: Vec<CommerceDeliveryItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountAchievement {
    pub id: u64,
    #[serde(default)]
    pub current: Option<u64>,
    #[serde(default)]
    pub max: Option<u64>,
    #[serde(default)]
    pub done: bool,
    #[serde(default)]
    pub bits: Vec<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AchievementDef {
    pub id: u64,
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub requirement: String,
    #[serde(default)]
    pub locked_text: String,
    #[serde(default)]
    pub bits: Vec<serde_json::Value>,
}

// === Concise LLM-Friendly Summaries ===

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OwnedItemLocation {
    pub location: String,
    pub count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OwnedItemMatch {
    pub item_id: u64,
    pub name: String,
    pub rarity: String,
    pub item_type: String,
    pub total_count: u64,
    pub locations: Vec<OwnedItemLocation>,
}

impl Gw2Client {
    pub fn new(cache: CacheStore) -> Result<Self> {
        Self::with_base_url(cache, GW2_API_BASE)
    }

    pub fn with_base_url(cache: CacheStore, base_url: impl Into<String>) -> Result<Self> {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let http = Client::builder()
            .user_agent("guild-wars-2-mcp/0.1")
            .timeout(Duration::from_secs(20))
            .build()?;
        Ok(Self {
            http,
            cache,
            limiter: Arc::new(Mutex::new(RateLimiter::new(150.0, 4.5))),
            base_url: base_url.into().trim_end_matches('/').to_string(),
        })
    }

    pub fn cache(&self) -> &CacheStore {
        &self.cache
    }

    async fn acquire_rate_limit(&self) {
        let wait = {
            let mut guard = self.limiter.lock().await;
            guard.take_wait()
        };
        if let Some(d) = wait {
            tokio::time::sleep(d).await;
        }
    }

    async fn get_json<T: DeserializeOwned>(
        &self,
        path: &str,
        api_key: Option<&str>,
    ) -> Result<T> {
        self.acquire_rate_limit().await;
        let url = format!("{}{path}", self.base_url);
        let mut req = self.http.get(&url);
        if let Some(key) = api_key {
            req = req.bearer_auth(key);
        }

        let resp = req.send().await?;
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            let message = serde_json::from_str::<serde_json::Value>(&text)
                .ok()
                .and_then(|v| v["text"].as_str().map(|s| s.to_string()))
                .unwrap_or(text);
            return Err(CoreError::ApiError {
                status: status.as_u16(),
                message,
            });
        }

        Ok(resp.json::<T>().await?)
    }

    pub async fn token_info(&self, api_key: &str) -> Result<TokenInfo> {
        let key_tag = short_key_fingerprint(api_key);
        if let Some(cached) = self.cache.get_json::<TokenInfo>("tokeninfo", &key_tag).await? {
            return Ok(cached);
        }
        let info: TokenInfo = self.get_json("/tokeninfo", Some(api_key)).await?;
        let _ = self
            .cache
            .set_json("tokeninfo", &key_tag, &info, TOKENINFO_TTL_SECS)
            .await;
        Ok(info)
    }

    pub async fn ensure_permission(&self, api_key: &str, scope: &str) -> Result<TokenInfo> {
        let info = self.token_info(api_key).await?;
        if !info.permissions.iter().any(|p| p == scope) {
            return Err(CoreError::MissingPermission(scope.to_string()));
        }
        Ok(info)
    }

    pub async fn get_account_summary(&self, api_key: &str) -> Result<serde_json::Value> {
        let token = self.ensure_permission(api_key, "account").await?;
        let acct: AccountInfo = self.get_json("/account", Some(api_key)).await?;

        Ok(serde_json::json!({
            "account_name": acct.name,
            "created": acct.created,
            "playtime": format_playtime(acct.age),
            "expansions_access": acct.access,
            "commander": acct.commander,
            "fractal_level": acct.fractal_level,
            "wvw_rank": acct.wvw_rank,
            "daily_ap": acct.daily_ap,
            "monthly_ap": acct.monthly_ap,
            "guild_count": acct.guilds.len(),
            "api_key_name": token.name,
            "api_key_permissions": token.permissions,
        }))
    }

    pub async fn get_currencies_map(&self) -> Result<HashMap<u64, CurrencyInfo>> {
        if let Some(cached) = self
            .cache
            .get_json::<Vec<CurrencyInfo>>("static", "currencies_all")
            .await?
        {
            return Ok(cached.into_iter().map(|c| (c.id, c)).collect());
        }

        let list: Vec<CurrencyInfo> = self.get_json("/currencies?ids=all", None).await?;
        let _ = self
            .cache
            .set_json("static", "currencies_all", &list, CURRENCIES_TTL_SECS)
            .await;
        Ok(list.into_iter().map(|c| (c.id, c)).collect())
    }

    pub async fn get_wallet(
        &self,
        api_key: &str,
        filter: Option<&str>,
    ) -> Result<Vec<serde_json::Value>> {
        self.ensure_permission(api_key, "wallet").await?;
        let (wallet, currencies) = tokio::try_join!(
            self.get_json::<Vec<WalletEntry>>("/account/wallet", Some(api_key)),
            self.get_currencies_map()
        )?;

        let needle = filter.map(|f| f.trim().to_lowercase()).filter(|f| !f.is_empty());
        let mut out = Vec::new();
        for entry in wallet {
            if entry.value == 0 && needle.is_none() {
                continue;
            }
            let name = currencies
                .get(&entry.id)
                .map(|c| c.name.clone())
                .unwrap_or_else(|| format!("Currency #{}", entry.id));

            if let Some(ref q) = needle {
                if !name.to_lowercase().contains(q) {
                    continue;
                }
            }

            let formatted = if entry.id == 1 {
                format_coins(entry.value as i64)
            } else {
                entry.value.to_string()
            };

            out.push(serde_json::json!({
                "id": entry.id,
                "name": name,
                "amount": entry.value,
                "formatted": formatted,
            }));
        }
        Ok(out)
    }

    /// Resolve item definitions by IDs using SQLite cache + batched `/v2/items?ids=...`.
    pub async fn get_items_by_ids(&self, ids: &[u64]) -> Result<HashMap<u64, ItemInfo>> {
        let unique: Vec<u64> = ids
            .iter()
            .copied()
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();

        let cached = self.cache.get_items(&unique).await?;
        let mut map: HashMap<u64, ItemInfo> = cached.into_iter().map(|i| (i.id, i)).collect();

        let missing: Vec<u64> = unique
            .into_iter()
            .filter(|id| !map.contains_key(id))
            .collect();

        for chunk in missing.chunks(200) {
            let ids_param = chunk
                .iter()
                .map(|id| id.to_string())
                .collect::<Vec<_>>()
                .join(",");
            match self
                .get_json::<Vec<ItemInfo>>(&format!("/items?ids={ids_param}"), None)
                .await
            {
                Ok(fetched) => {
                    let _ = self.cache.put_items(&fetched).await;
                    for item in fetched {
                        map.insert(item.id, item);
                    }
                }
                Err(CoreError::ApiError {
                    status: 404,
                    ..
                }) => {
                    // Some obsolete/unlisted item IDs 404 when queried alone
                }
                Err(e) => return Err(e),
            }
        }

        Ok(map)
    }

    /// Resolve items purely from SQLite `item_cache` and `/v2/items` (numeric IDs).
    pub async fn lookup_items(&self, query: &str, limit: usize) -> Result<Vec<ItemInfo>> {
        let trimmed = query.trim();
        let limit = limit.clamp(1, 20);

        if trimmed.is_empty() {
            return Ok(Vec::new());
        }

        if let Ok(id) = trimmed.parse::<u64>() {
            let map = self.get_items_by_ids(&[id]).await?;
            return Ok(map.into_values().collect());
        }

        self.cache.search_items_by_name(trimmed, limit).await
    }

    /// Incrementally populate SQLite `item_cache` from the official GW2 API v2.
    ///
    /// Fetches the target ID list from `/v2/commerce/prices` (`Tradable`) or `/v2/items` (`All`),
    /// skips any item IDs already stored in `item_cache`, and fetches remaining items in polite,
    /// rate-limited batches of 200. Pass an optional `shutdown` watch receiver to stop cleanly
    /// between batches (all completed batches remain committed in SQLite).
    pub async fn sync_items(
        &self,
        scope: ItemSyncScope,
        shutdown: Option<tokio::sync::watch::Receiver<bool>>,
    ) -> Result<ItemSyncReport> {
        self.sync_items_with_fetcher(
            scope,
            shutdown,
            SYNC_BATCH_DELAY,
            SYNC_RETRY_DELAY,
            |endpoint| async move { self.get_json::<Vec<u64>>(endpoint, None).await },
            |path| async move { self.get_json::<Vec<ItemInfo>>(&path, None).await },
        )
        .await
    }

    async fn sync_items_with_fetcher<FIds, FutIds, FBatch, FutBatch>(
        &self,
        scope: ItemSyncScope,
        mut shutdown: Option<tokio::sync::watch::Receiver<bool>>,
        batch_delay: Duration,
        retry_delay: Duration,
        mut fetch_ids: FIds,
        mut fetch_batch: FBatch,
    ) -> Result<ItemSyncReport>
    where
        FIds: FnMut(&'static str) -> FutIds,
        FutIds: std::future::Future<Output = Result<Vec<u64>>>,
        FBatch: FnMut(String) -> FutBatch,
        FutBatch: std::future::Future<Output = Result<Vec<ItemInfo>>>,
    {
        tracing::info!(
            scope = scope.as_str(),
            endpoint = scope.id_endpoint(),
            "Fetching item ID catalog from GW2 API v2"
        );
        let remote_ids = fetch_ids(scope.id_endpoint()).await?;
        let cached_ids = self.cache.get_cached_item_ids().await?;

        let missing: Vec<u64> = remote_ids
            .iter()
            .copied()
            .filter(|id| !cached_ids.contains(id))
            .collect();

        let mut report = ItemSyncReport {
            scope: scope.as_str().to_string(),
            total_remote_ids: remote_ids.len(),
            already_cached: remote_ids.len().saturating_sub(missing.len()),
            fetched: 0,
            failed_batches: 0,
            interrupted: false,
        };

        if missing.is_empty() {
            tracing::info!(
                scope = scope.as_str(),
                total = report.total_remote_ids,
                "Local item_cache is already up to date"
            );
            return Ok(report);
        }

        let total_batches = missing.len().div_ceil(SYNC_BATCH_SIZE);
        tracing::info!(
            scope = scope.as_str(),
            total_remote_ids = report.total_remote_ids,
            already_cached = report.already_cached,
            missing = missing.len(),
            batches = total_batches,
            "Starting incremental GW2 item catalog sync"
        );

        let mut consecutive_failures = 0usize;

        for (batch_idx, chunk) in missing.chunks(SYNC_BATCH_SIZE).enumerate() {
            if is_shutdown_requested(&shutdown) {
                report.interrupted = true;
                tracing::info!(
                    fetched = report.fetched,
                    remaining = missing.len().saturating_sub(batch_idx * SYNC_BATCH_SIZE),
                    "Item sync interrupted; completed batches are saved in SQLite"
                );
                break;
            }

            if batch_idx > 0
                && !batch_delay.is_zero()
                && sleep_or_shutdown(batch_delay, &mut shutdown).await
            {
                report.interrupted = true;
                tracing::info!(
                    fetched = report.fetched,
                    remaining = missing.len().saturating_sub(batch_idx * SYNC_BATCH_SIZE),
                    "Item sync interrupted; completed batches are saved in SQLite"
                );
                break;
            }

            let ids_param = chunk
                .iter()
                .map(|id| id.to_string())
                .collect::<Vec<_>>()
                .join(",");
            let path = format!("/items?ids={ids_param}");

            let mut attempt = 0u8;
            loop {
                match fetch_batch(path.clone()).await {
                    Ok(fetched) => {
                        consecutive_failures = 0;
                        self.cache.put_items(&fetched).await?;
                        report.fetched += fetched.len();
                        break;
                    }
                    Err(CoreError::ApiError { status: 404, .. }) => {
                        // Obsolete or unlisted item IDs can return 404
                        consecutive_failures = 0;
                        tracing::debug!(batch = batch_idx + 1, "Skipped 404 item batch");
                        break;
                    }
                    Err(CoreError::ApiError { status, ref message })
                        if matches!(status, 429 | 502 | 503 | 504) && attempt == 0 =>
                    {
                        attempt += 1;
                        tracing::warn!(
                            batch = batch_idx + 1,
                            status,
                            message = %message,
                            "Transient GW2 API error during item sync; backing off before retry"
                        );
                        if !retry_delay.is_zero()
                            && sleep_or_shutdown(retry_delay, &mut shutdown).await
                        {
                            report.interrupted = true;
                            break;
                        }
                    }
                    Err(err) => {
                        report.failed_batches += 1;
                        consecutive_failures += 1;
                        tracing::warn!(
                            batch = batch_idx + 1,
                            total_batches,
                            error = %err,
                            "Failed to fetch item sync batch"
                        );
                        if consecutive_failures >= SYNC_MAX_CONSECUTIVE_FAILURES {
                            return Err(err);
                        }
                        break;
                    }
                }
            }

            if report.interrupted {
                break;
            }

            let done_batches = batch_idx + 1;
            if done_batches % 25 == 0 || done_batches == total_batches {
                tracing::info!(
                    scope = scope.as_str(),
                    batches = format!("{done_batches}/{total_batches}"),
                    fetched = report.fetched,
                    failed_batches = report.failed_batches,
                    "Item catalog sync progress"
                );
            }
        }

        Ok(report)
    }

    /// Search bank, material storage, shared inventory, and character bags for items matching `query`.
    pub async fn search_owned_items(
        &self,
        api_key: &str,
        query: &str,
        include_characters: bool,
    ) -> Result<Vec<OwnedItemMatch>> {
        let token = self.ensure_permission(api_key, "inventories").await?;
        let has_characters = token.permissions.iter().any(|p| p == "characters");

        // Accumulate item_id -> (location -> count)
        let mut counts: HashMap<u64, BTreeMap<String, u64>> = HashMap::new();

        let (bank_res, mats_res, shared_res) = tokio::join!(
            self.get_json::<Vec<Option<InventorySlot>>>("/account/bank", Some(api_key)),
            self.get_json::<Vec<MaterialEntry>>("/account/materials", Some(api_key)),
            self.get_json::<Vec<Option<InventorySlot>>>("/account/inventory", Some(api_key)),
        );

        if let Ok(bank) = bank_res {
            for slot in bank.into_iter().flatten() {
                *counts
                    .entry(slot.id)
                    .or_default()
                    .entry("Bank".to_string())
                    .or_insert(0) += slot.count;
            }
        }
        if let Ok(mats) = mats_res {
            for mat in mats {
                if mat.count > 0 {
                    *counts
                        .entry(mat.id)
                        .or_default()
                        .entry("Material Storage".to_string())
                        .or_insert(0) += mat.count;
                }
            }
        }
        if let Ok(shared) = shared_res {
            for slot in shared.into_iter().flatten() {
                *counts
                    .entry(slot.id)
                    .or_default()
                    .entry("Shared Inventory".to_string())
                    .or_insert(0) += slot.count;
            }
        }

        if include_characters && has_characters {
            if let Ok(chars) = self
                .get_json::<Vec<CharacterFull>>("/characters?ids=all", Some(api_key))
                .await
            {
                for ch in chars {
                    let loc = format!("Character: {}", ch.name);
                    for bag in ch.bags.into_iter().flatten() {
                        for slot in bag.inventory.into_iter().flatten() {
                            *counts
                                .entry(slot.id)
                                .or_default()
                                .entry(loc.clone())
                                .or_insert(0) += slot.count;
                        }
                    }
                }
            }
        }

        let all_ids: Vec<u64> = counts.keys().copied().collect();
        let items_map = self.get_items_by_ids(&all_ids).await?;

        let trimmed = query.trim();
        let numeric_id = trimmed.parse::<u64>().ok();
        let needle = trimmed.to_lowercase();

        let mut matches = Vec::new();
        for (item_id, loc_map) in counts {
            let info = items_map.get(&item_id);
            let name = info
                .map(|i| i.name.clone())
                .unwrap_or_else(|| format!("Unknown Item #{item_id}"));

            let is_match = if let Some(target_id) = numeric_id {
                item_id == target_id
            } else if needle.is_empty() {
                true
            } else {
                name.to_lowercase().contains(&needle)
            };

            if !is_match {
                continue;
            }

            let total_count: u64 = loc_map.values().sum();
            let locations = loc_map
                .into_iter()
                .map(|(location, count)| OwnedItemLocation { location, count })
                .collect();

            matches.push(OwnedItemMatch {
                item_id,
                name,
                rarity: info.map(|i| i.rarity.clone()).unwrap_or_default(),
                item_type: info.map(|i| i.item_type.clone()).unwrap_or_default(),
                total_count,
                locations,
            });
        }

        matches.sort_by(|a, b| b.total_count.cmp(&a.total_count).then(a.name.cmp(&b.name)));
        matches.truncate(40);
        Ok(matches)
    }

    pub async fn list_characters(&self, api_key: &str) -> Result<Vec<serde_json::Value>> {
        self.ensure_permission(api_key, "characters").await?;
        let chars: Vec<CharacterFull> = self.get_json("/characters?ids=all", Some(api_key)).await?;
        Ok(chars
            .into_iter()
            .map(|c| {
                let crafting: Vec<String> = c
                    .crafting
                    .into_iter()
                    .map(|cr| {
                        let active = if cr.active { "" } else { " (inactive)" };
                        format!("{} {}{}", cr.discipline, cr.rating, active)
                    })
                    .collect();
                serde_json::json!({
                    "name": c.name,
                    "profession": c.profession,
                    "race": c.race,
                    "level": c.level,
                    "playtime": format_playtime(c.age),
                    "crafting": crafting,
                })
            })
            .collect())
    }

    pub async fn get_character_details(
        &self,
        api_key: &str,
        character_name: &str,
    ) -> Result<serde_json::Value> {
        self.ensure_permission(api_key, "characters").await?;
        let encoded: String =
            url::form_urlencoded::byte_serialize(character_name.as_bytes()).collect();
        let ch: CharacterFull = self
            .get_json(&format!("/characters/{encoded}"), Some(api_key))
            .await?;

        let mut item_ids: Vec<u64> = Vec::new();
        for eq in &ch.equipment {
            item_ids.push(eq.id);
            item_ids.extend(&eq.upgrades);
            item_ids.extend(&eq.infusions);
        }
        let items_map = self.get_items_by_ids(&item_ids).await?;

        let equipment: Vec<serde_json::Value> = ch
            .equipment
            .iter()
            .map(|eq| {
                let item = items_map.get(&eq.id);
                let upgrades: Vec<String> = eq
                    .upgrades
                    .iter()
                    .map(|id| {
                        items_map
                            .get(id)
                            .map(|i| i.name.clone())
                            .unwrap_or_else(|| format!("#{id}"))
                    })
                    .collect();
                let infusions: Vec<String> = eq
                    .infusions
                    .iter()
                    .map(|id| {
                        items_map
                            .get(id)
                            .map(|i| i.name.clone())
                            .unwrap_or_else(|| format!("#{id}"))
                    })
                    .collect();
                serde_json::json!({
                    "slot": eq.slot,
                    "item_id": eq.id,
                    "name": item.map(|i| i.name.as_str()).unwrap_or("Unknown"),
                    "rarity": item.map(|i| i.rarity.as_str()).unwrap_or(""),
                    "upgrades": upgrades,
                    "infusions": infusions,
                    "selected_stats": eq.stats,
                })
            })
            .collect();

        Ok(serde_json::json!({
            "name": ch.name,
            "race": ch.race,
            "profession": ch.profession,
            "level": ch.level,
            "created": ch.created,
            "playtime": format_playtime(ch.age),
            "deaths": ch.deaths,
            "crafting": ch.crafting,
            "equipment": equipment,
        }))
    }

    pub async fn get_wizards_vault(&self, api_key: &str) -> Result<serde_json::Value> {
        self.ensure_permission(api_key, "progression").await?;
        let (daily, weekly, special) = tokio::join!(
            self.get_json::<WizardsVaultListing>("/account/wizardsvault/daily", Some(api_key)),
            self.get_json::<WizardsVaultListing>("/account/wizardsvault/weekly", Some(api_key)),
            self.get_json::<WizardsVaultListing>("/account/wizardsvault/special", Some(api_key)),
        );

        Ok(serde_json::json!({
            "daily": daily.ok(),
            "weekly": weekly.ok(),
            "special": special.ok(),
        }))
    }

    pub async fn get_trading_post_activity(&self, api_key: &str) -> Result<serde_json::Value> {
        self.ensure_permission(api_key, "tradingpost").await?;
        let (buys, sells, delivery) = tokio::try_join!(
            self.get_json::<Vec<CommerceTransaction>>("/commerce/transactions/current/buys", Some(api_key)),
            self.get_json::<Vec<CommerceTransaction>>("/commerce/transactions/current/sells", Some(api_key)),
            self.get_json::<CommerceDelivery>("/commerce/delivery", Some(api_key)),
        )?;

        let mut item_ids: Vec<u64> = Vec::new();
        item_ids.extend(buys.iter().map(|t| t.item_id));
        item_ids.extend(sells.iter().map(|t| t.item_id));
        item_ids.extend(delivery.items.iter().map(|i| i.id));
        let items_map = self.get_items_by_ids(&item_ids).await?;

        let map_tx = |txs: Vec<CommerceTransaction>| -> Vec<serde_json::Value> {
            txs.into_iter()
                .take(30)
                .map(|t| {
                    let name = items_map
                        .get(&t.item_id)
                        .map(|i| i.name.clone())
                        .unwrap_or_else(|| format!("#{}", t.item_id));
                    serde_json::json!({
                        "item_id": t.item_id,
                        "name": name,
                        "quantity": t.quantity,
                        "unit_price": format_coins(t.price as i64),
                        "total_value": format_coins((t.price * t.quantity) as i64),
                        "created": t.created,
                    })
                })
                .collect()
        };

        let delivery_items: Vec<serde_json::Value> = delivery
            .items
            .into_iter()
            .map(|i| {
                let name = items_map
                    .get(&i.id)
                    .map(|info| info.name.clone())
                    .unwrap_or_else(|| format!("#{}", i.id));
                serde_json::json!({
                    "item_id": i.id,
                    "name": name,
                    "count": i.count,
                })
            })
            .collect();

        Ok(serde_json::json!({
            "delivery_box": {
                "coins_copper": delivery.coins,
                "coins_formatted": format_coins(delivery.coins as i64),
                "items": delivery_items,
            },
            "current_buys": map_tx(buys),
            "current_sells": map_tx(sells),
        }))
    }

    pub async fn get_tp_prices(&self, ids: &[u64]) -> Result<Vec<serde_json::Value>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        let unique: Vec<u64> = ids
            .iter()
            .copied()
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();

        let items_map = self.get_items_by_ids(&unique).await?;
        let mut price_map: HashMap<u64, TpPrice> = HashMap::new();
        let mut missing = Vec::new();

        for id in &unique {
            if let Some(cached) = self.cache.get_json::<TpPrice>("tp", &id.to_string()).await? {
                price_map.insert(*id, cached);
            } else {
                missing.push(*id);
            }
        }

        for chunk in missing.chunks(200) {
            let ids_param = chunk
                .iter()
                .map(|id| id.to_string())
                .collect::<Vec<_>>()
                .join(",");
            match self
                .get_json::<Vec<TpPrice>>(&format!("/commerce/prices?ids={ids_param}"), None)
                .await
            {
                Ok(prices) => {
                    for p in prices {
                        let _ = self
                            .cache
                            .set_json("tp", &p.id.to_string(), &p, TP_PRICE_TTL_SECS)
                            .await;
                        price_map.insert(p.id, p);
                    }
                }
                Err(CoreError::ApiError { status, .. })
                    if status == StatusCode::NOT_FOUND.as_u16() =>
                {
                    // Account-bound / non-tradable items return 404
                }
                Err(e) => return Err(e),
            }
        }

        let mut out = Vec::new();
        for id in unique {
            let name = items_map
                .get(&id)
                .map(|i| i.name.clone())
                .unwrap_or_else(|| format!("Item #{id}"));
            if let Some(p) = price_map.get(&id) {
                let profit_after_tax =
                    (p.sells.unit_price as f64 * 0.85).round() as i64 - p.buys.unit_price as i64;
                out.push(serde_json::json!({
                    "item_id": id,
                    "name": name,
                    "buy_order_price": format_coins(p.buys.unit_price as i64),
                    "buy_order_copper": p.buys.unit_price,
                    "buy_quantity": p.buys.quantity,
                    "sell_listing_price": format_coins(p.sells.unit_price as i64),
                    "sell_listing_copper": p.sells.unit_price,
                    "sell_quantity": p.sells.quantity,
                    "flip_profit_after_15pct_tax": format_coins(profit_after_tax),
                }));
            } else {
                out.push(serde_json::json!({
                    "item_id": id,
                    "name": name,
                    "tradable": false,
                    "note": "Not listed on the Trading Post (likely account-bound or no active listings).",
                }));
            }
        }
        Ok(out)
    }

    pub async fn get_recipes_for_output(&self, output_item_id: u64) -> Result<Vec<serde_json::Value>> {
        let cache_key = format!("output:{output_item_id}");
        let recipes: Vec<RecipeInfo> = if let Some(cached) =
            self.cache.get_json::<Vec<RecipeInfo>>("recipes", &cache_key).await?
        {
            cached
        } else {
            let recipe_ids: Vec<u64> = self
                .get_json(&format!("/recipes/search?output={output_item_id}"), None)
                .await?;
            if recipe_ids.is_empty() {
                return Ok(Vec::new());
            }
            let ids_param = recipe_ids
                .iter()
                .take(20)
                .map(|id| id.to_string())
                .collect::<Vec<_>>()
                .join(",");
            let fetched: Vec<RecipeInfo> = self
                .get_json(&format!("/recipes?ids={ids_param}"), None)
                .await?;
            let _ = self
                .cache
                .set_json("recipes", &cache_key, &fetched, RECIPE_TTL_SECS)
                .await;
            fetched
        };

        // Resolve all item IDs (output + ingredients) & TP prices
        let mut all_ids = vec![output_item_id];
        for r in &recipes {
            for ing in &r.ingredients {
                all_ids.push(ing.item_id);
            }
        }
        let items_map = self.get_items_by_ids(&all_ids).await?;
        let prices_list = self.get_tp_prices(&all_ids).await.unwrap_or_default();
        let sell_copper: HashMap<u64, u64> = prices_list
            .iter()
            .filter_map(|v| Some((v["item_id"].as_u64()?, v["sell_listing_copper"].as_u64()?)))
            .collect();

        let out = recipes
            .into_iter()
            .map(|r| {
                let mut total_craft_copper: u64 = 0;
                let ingredients: Vec<serde_json::Value> = r
                    .ingredients
                    .iter()
                    .map(|ing| {
                        let name = items_map
                            .get(&ing.item_id)
                            .map(|i| i.name.clone())
                            .unwrap_or_else(|| format!("#{}", ing.item_id));
                        let unit_c = sell_copper.get(&ing.item_id).copied();
                        if let Some(c) = unit_c {
                            total_craft_copper += c * ing.count;
                        }
                        serde_json::json!({
                            "item_id": ing.item_id,
                            "name": name,
                            "count": ing.count,
                            "tp_sell_unit": unit_c.map(|c| format_coins(c as i64)),
                        })
                    })
                    .collect();

                let output_name = items_map
                    .get(&r.output_item_id)
                    .map(|i| i.name.clone())
                    .unwrap_or_else(|| format!("#{}", r.output_item_id));

                serde_json::json!({
                    "recipe_id": r.id,
                    "output_item_id": r.output_item_id,
                    "output_name": output_name,
                    "output_count": r.output_item_count,
                    "disciplines": r.disciplines,
                    "min_rating": r.min_rating,
                    "flags": r.flags,
                    "ingredients": ingredients,
                    "estimated_tp_ingredient_cost": format_coins(total_craft_copper as i64),
                })
            })
            .collect();

        Ok(out)
    }

    /// Check account unlocks for dyes, minis, mounts, gliders, titles, outfits, or skins.
    pub async fn check_unlocks(
        &self,
        api_key: &str,
        category: &str,
        query: Option<&str>,
    ) -> Result<serde_json::Value> {
        self.ensure_permission(api_key, "unlocks").await?;
        let cat = category.trim().to_lowercase();
        let needle = query.map(|q| q.trim().to_lowercase()).filter(|q| !q.is_empty());

        match cat.as_str() {
            "mounts" => {
                let unlocked: Vec<String> =
                    self.get_json("/account/mounts/types", Some(api_key)).await?;
                Ok(serde_json::json!({
                    "category": "mounts",
                    "count": unlocked.len(),
                    "unlocked": unlocked,
                }))
            }
            "dyes" | "minis" | "gliders" | "titles" | "outfits" => {
                let (acct_ep, def_ep) = match cat.as_str() {
                    "dyes" => ("/account/dyes", "/colors?ids=all"),
                    "minis" => ("/account/minis", "/minis?ids=all"),
                    "gliders" => ("/account/gliders", "/gliders?ids=all"),
                    "titles" => ("/account/titles", "/titles?ids=all"),
                    "outfits" => ("/account/outfits", "/outfits?ids=all"),
                    _ => unreachable!(),
                };

                let unlocked_ids: Vec<u64> = self.get_json(acct_ep, Some(api_key)).await?;
                let unlocked_set: HashSet<u64> = unlocked_ids.iter().copied().collect();

                let defs: Vec<serde_json::Value> = if let Some(cached) =
                    self.cache.get_json::<Vec<serde_json::Value>>("static", def_ep).await?
                {
                    cached
                } else {
                    let fetched: Vec<serde_json::Value> = self.get_json(def_ep, None).await?;
                    let _ = self
                        .cache
                        .set_json("static", def_ep, &fetched, STATIC_DEF_TTL_SECS)
                        .await;
                    fetched
                };

                let mut matched = Vec::new();
                for def in defs {
                    let Some(id) = def["id"].as_u64() else { continue };
                    let name = def["name"].as_str().unwrap_or_default();
                    let is_unlocked = unlocked_set.contains(&id);

                    if let Some(ref q) = needle {
                        if name.to_lowercase().contains(q) {
                            matched.push(serde_json::json!({
                                "id": id,
                                "name": name,
                                "unlocked": is_unlocked,
                            }));
                        }
                    } else if is_unlocked {
                        matched.push(serde_json::json!({
                            "id": id,
                            "name": name,
                            "unlocked": true,
                        }));
                    }
                }
                matched.truncate(50);

                Ok(serde_json::json!({
                    "category": cat,
                    "total_unlocked": unlocked_set.len(),
                    "matches": matched,
                }))
            }
            "skins" => {
                let unlocked_ids: Vec<u64> = self.get_json("/account/skins", Some(api_key)).await?;
                Ok(serde_json::json!({
                    "category": "skins",
                    "total_unlocked": unlocked_ids.len(),
                    "note": "To check a specific skin, look up its skin ID via item details (lookup_item) or web search and check against unlocked skin IDs.",
                    "sample_count": unlocked_ids.len(),
                }))
            }
            _ => Err(CoreError::Other(format!(
                "Unsupported unlock category '{category}'. Supported: mounts, dyes, minis, gliders, titles, outfits, skins."
            ))),
        }
    }

    /// Check account achievement progress by achievement IDs or name filter (against in-progress/completed achievements).
    pub async fn search_achievements(
        &self,
        api_key: &str,
        query: &str,
    ) -> Result<Vec<serde_json::Value>> {
        self.ensure_permission(api_key, "progression").await?;
        let acct_achs: Vec<AccountAchievement> =
            self.get_json("/account/achievements", Some(api_key)).await?;
        let progress_map: HashMap<u64, AccountAchievement> =
            acct_achs.into_iter().map(|a| (a.id, a)).collect();

        let trimmed = query.trim();
        if let Ok(id) = trimmed.parse::<u64>() {
            let defs: Vec<AchievementDef> = self
                .get_json(&format!("/achievements?ids={id}"), None)
                .await?;
            return Ok(defs
                .into_iter()
                .map(|def| format_achievement_status(&def, progress_map.get(&def.id)))
                .collect());
        }

        // Load cached achievement metadata for the user's tracked achievements (batched)
        let needle = trimmed.to_lowercase();
        let all_ids: Vec<u64> = progress_map.keys().copied().collect();
        let mut results = Vec::new();

        // Check in-memory/sqlite cache of achievement names first
        let mut missing_ids = Vec::new();
        let mut defs: Vec<AchievementDef> = Vec::new();
        for id in &all_ids {
            if let Some(d) = self
                .cache
                .get_json::<AchievementDef>("ach_def", &id.to_string())
                .await?
            {
                defs.push(d);
            } else {
                missing_ids.push(*id);
            }
        }

        // Fetch up to 600 uncached achievement definitions per call so it stays responsive
        for chunk in missing_ids.iter().take(600).collect::<Vec<_>>().chunks(200) {
            let ids_param = chunk
                .iter()
                .map(|id| id.to_string())
                .collect::<Vec<_>>()
                .join(",");
            if let Ok(fetched) = self
                .get_json::<Vec<AchievementDef>>(&format!("/achievements?ids={ids_param}"), None)
                .await
            {
                for d in fetched {
                    let _ = self
                        .cache
                        .set_json("ach_def", &d.id.to_string(), &d, STATIC_DEF_TTL_SECS * 7)
                        .await;
                    defs.push(d);
                }
            }
        }

        for def in defs {
            if def.name.to_lowercase().contains(&needle)
                || def.description.to_lowercase().contains(&needle)
                || def.requirement.to_lowercase().contains(&needle)
            {
                results.push(format_achievement_status(&def, progress_map.get(&def.id)));
            }
        }

        results.truncate(20);
        Ok(results)
    }
}

fn format_achievement_status(
    def: &AchievementDef,
    prog: Option<&AccountAchievement>,
) -> serde_json::Value {
    serde_json::json!({
        "id": def.id,
        "name": def.name,
        "description": def.description,
        "requirement": def.requirement,
        "done": prog.map(|p| p.done).unwrap_or(false),
        "current": prog.and_then(|p| p.current),
        "max": prog.and_then(|p| p.max),
        "completed_bits_count": prog.map(|p| p.bits.len()).unwrap_or(0),
        "total_bits_count": def.bits.len(),
    })
}

fn is_shutdown_requested(shutdown: &Option<tokio::sync::watch::Receiver<bool>>) -> bool {
    shutdown.as_ref().map(|rx| *rx.borrow()).unwrap_or(false)
}

async fn sleep_or_shutdown(
    duration: Duration,
    shutdown: &mut Option<tokio::sync::watch::Receiver<bool>>,
) -> bool {
    let Some(rx) = shutdown.as_mut() else {
        tokio::time::sleep(duration).await;
        return false;
    };

    if *rx.borrow() {
        return true;
    }

    tokio::select! {
        _ = tokio::time::sleep(duration) => false,
        res = rx.changed() => res.is_err() || *rx.borrow(),
    }
}

fn short_key_fingerprint(key: &str) -> String {
    // Non-reversible short identifier for local TTL cache keying (avoids storing raw key in cache_key)
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    key.hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn mock_item(id: u64, name: &str) -> ItemInfo {
        ItemInfo {
            id,
            name: name.to_string(),
            description: None,
            item_type: "CraftingMaterial".to_string(),
            rarity: "Exotic".to_string(),
            level: 0,
            vendor_value: 10,
            chat_link: None,
            flags: vec![],
            details: None,
        }
    }

    fn mock_items_for_path(path: &str) -> Vec<ItemInfo> {
        let ids_str = path.strip_prefix("/items?ids=").unwrap_or("");
        ids_str
            .split(',')
            .filter_map(|part| part.parse::<u64>().ok())
            .filter_map(|id| match id {
                19721 => Some(mock_item(19721, "Glob of Ectoplasm")),
                19976 => Some(mock_item(19976, "Mystic Coin")),
                46738 => Some(mock_item(46738, "Deldrimor Steel Ingot")),
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn test_incremental_sync_items_and_lookup() {
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::new(cache.clone()).unwrap();

        let requested_endpoints = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let requested_batches = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));

        // 1. Sync tradable items (/commerce/prices -> 19721, 19976)
        let ep_log = requested_endpoints.clone();
        let batch_log = requested_batches.clone();
        let tradable = client
            .sync_items_with_fetcher(
                ItemSyncScope::Tradable,
                None,
                Duration::ZERO,
                Duration::ZERO,
                move |endpoint| {
                    ep_log.lock().unwrap().push(endpoint.to_string());
                    async move { Ok(vec![19721, 19976]) }
                },
                move |path| {
                    batch_log.lock().unwrap().push(path.clone());
                    async move { Ok(mock_items_for_path(&path)) }
                },
            )
            .await
            .unwrap();
        assert_eq!(tradable.scope, "tradable");
        assert_eq!(tradable.total_remote_ids, 2);
        assert_eq!(tradable.already_cached, 0);
        assert_eq!(tradable.fetched, 2);
        assert!(!tradable.interrupted);
        assert_eq!(requested_endpoints.lock().unwrap().as_slice(), &["/commerce/prices"]);
        assert_eq!(requested_batches.lock().unwrap().as_slice(), &["/items?ids=19721,19976"]);

        // 2. Re-running tradable sync is a no-op (incremental)
        let rerun_batch_calls = Arc::new(AtomicUsize::new(0));
        let counter = rerun_batch_calls.clone();
        let rerun = client
            .sync_items_with_fetcher(
                ItemSyncScope::Tradable,
                None,
                Duration::ZERO,
                Duration::ZERO,
                |_| async move { Ok(vec![19721, 19976]) },
                move |path| {
                    counter.fetch_add(1, Ordering::SeqCst);
                    async move { Ok(mock_items_for_path(&path)) }
                },
            )
            .await
            .unwrap();
        assert_eq!(rerun.already_cached, 2);
        assert_eq!(rerun.fetched, 0);
        assert_eq!(rerun_batch_calls.load(Ordering::SeqCst), 0);

        // 3. Sync all items (/items -> 19721, 19976, 46738): fetches only the 1 missing item
        let ep_log = requested_endpoints.clone();
        let batch_log = requested_batches.clone();
        let all = client
            .sync_items_with_fetcher(
                ItemSyncScope::All,
                None,
                Duration::ZERO,
                Duration::ZERO,
                move |endpoint| {
                    ep_log.lock().unwrap().push(endpoint.to_string());
                    async move { Ok(vec![19721, 19976, 46738]) }
                },
                move |path| {
                    batch_log.lock().unwrap().push(path.clone());
                    async move { Ok(mock_items_for_path(&path)) }
                },
            )
            .await
            .unwrap();
        assert_eq!(all.scope, "all");
        assert_eq!(all.total_remote_ids, 3);
        assert_eq!(all.already_cached, 2);
        assert_eq!(all.fetched, 1);
        assert_eq!(
            requested_endpoints.lock().unwrap().as_slice(),
            &["/commerce/prices", "/items"]
        );
        assert_eq!(
            requested_batches.lock().unwrap().as_slice(),
            &["/items?ids=19721,19976", "/items?ids=46738"]
        );

        // 4. lookup_items resolves purely from SQLite item_cache (by name and cached numeric ID)
        let by_name = client.lookup_items("deldrimor", 5).await.unwrap();
        assert_eq!(by_name.len(), 1);
        assert_eq!(by_name[0].id, 46738);

        let by_id = client.lookup_items("19721", 5).await.unwrap();
        assert_eq!(by_id.len(), 1);
        assert_eq!(by_id[0].name, "Glob of Ectoplasm");
    }

    #[tokio::test]
    async fn test_sync_items_retries_transient_429_and_respects_shutdown() {
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::new(cache).unwrap();

        // Retry once on 429 and succeed on second attempt
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_clone = attempts.clone();
        let report = client
            .sync_items_with_fetcher(
                ItemSyncScope::Tradable,
                None,
                Duration::ZERO,
                Duration::ZERO,
                |_| async move { Ok(vec![19721]) },
                move |path| {
                    let n = attempts_clone.fetch_add(1, Ordering::SeqCst);
                    async move {
                        if n == 0 {
                            Err(CoreError::ApiError {
                                status: 429,
                                message: "rate limited".into(),
                            })
                        } else {
                            Ok(mock_items_for_path(&path))
                        }
                    }
                },
            )
            .await
            .unwrap();
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(report.fetched, 1);
        assert_eq!(report.failed_batches, 0);

        // Respect shutdown signal before fetching remaining batches
        let (tx, rx) = tokio::sync::watch::channel(true);
        let _keep_tx = tx;
        let stopped = client
            .sync_items_with_fetcher(
                ItemSyncScope::All,
                Some(rx),
                Duration::ZERO,
                Duration::ZERO,
                |_| async move { Ok(vec![19721, 19976]) },
                |_| async move { panic!("should not fetch when already shutting down") },
            )
            .await
            .unwrap();
        assert!(stopped.interrupted);
        assert_eq!(stopped.already_cached, 1);
        assert_eq!(stopped.fetched, 0);
    }
}
