use chrono::{DateTime, Timelike, Utc};
use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Semaphore};
use tokio::task::JoinSet;

use crate::cache::CacheStore;
use crate::error::{CoreError, Result};
use crate::format::{format_coins, format_playtime};

const GW2_API_BASE: &str = "https://api.guildwars2.com/v2";
const TOKENINFO_TTL_SECS: i64 = 120;
const ACCOUNT_CACHE_TTL_SECS: i64 = 150;
const ACCOUNT_CACHE_NAMESPACE: &str = "account";
const CURRENCIES_TTL_SECS: i64 = 24 * 3600;
const TP_PRICE_TTL_SECS: i64 = 180;
const GEM_EXCHANGE_TTL_SECS: i64 = 120;
const DEFAULT_GEM_EXCHANGE_COINS_COPPER: u64 = 1_000_000; // 100g
const DEFAULT_GEM_EXCHANGE_GEMS: u64 = 100;
const DEFAULT_TP_LISTING_DEPTH: usize = 10;
const MAX_TP_LISTING_DEPTH: usize = 50;
const MAX_TP_LISTING_ITEMS: usize = 25;
const DEFAULT_TP_HISTORY_LIMIT: usize = 30;
const MAX_TP_HISTORY_LIMIT: usize = 200;
const RECIPE_TTL_SECS: i64 = 24 * 3600;
const STATIC_DEF_TTL_SECS: i64 = 24 * 3600;
const WIZARDS_VAULT_SEASON_TTL_SECS: i64 = 6 * 3600;
const ACHIEVEMENT_CATALOG_TTL_SECS: i64 = 6 * 3600;
const ACHIEVEMENT_DEF_CACHE_NS: &str = "ach_def_v2";
const MASTERY_POINT_INDEX_CACHE_KEY: &str = "mastery_point_sources_index_v1";
const MASTERY_INDEX_FETCH_CONCURRENCY: usize = 4;
const NEGATIVE_CACHE_TTL_SECS: i64 = 60;
const DAILY_ROTATION_TTL_SECS: i64 = 300;
const DAILY_FRACTALS_CATEGORY_ID: u64 = 88;
const MAX_DAILY_WEEKLY_CATEGORIES_INPUT: usize = 32;
const MAX_ACHIEVEMENT_QUERIES: usize = 50;
const MAX_CATEGORY_EXPANDED_BITS: usize = 500;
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

#[cfg(test)]
type MockResponder = Arc<dyn Fn(&str) -> Result<serde_json::Value> + Send + Sync>;

#[derive(Clone)]
pub struct Gw2Client {
    http: Client,
    cache: CacheStore,
    limiter: Arc<Mutex<RateLimiter>>,
    mastery_index_lock: Arc<Mutex<()>>,
    base_url: String,
    #[cfg(test)]
    mock_responder: Option<MockResponder>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_skin: Option<u64>,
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
pub struct GemExchangeQuote {
    pub coins_per_gem: u64,
    pub quantity: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TpListingEntry {
    pub listings: u64,
    pub unit_price: u64,
    pub quantity: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TpListing {
    pub id: u64,
    #[serde(default)]
    pub buys: Vec<TpListingEntry>,
    #[serde(default)]
    pub sells: Vec<TpListingEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CachedTpListing {
    id: u64,
    total_buy_tiers: usize,
    total_buy_listings: u64,
    total_buy_quantity: u64,
    total_sell_tiers: usize,
    total_sell_listings: u64,
    total_sell_quantity: u64,
    buys: Vec<TpListingEntry>,
    sells: Vec<TpListingEntry>,
}

impl From<TpListing> for CachedTpListing {
    fn from(mut listing: TpListing) -> Self {
        let total_buy_tiers = listing.buys.len();
        let total_buy_listings = listing
            .buys
            .iter()
            .fold(0u64, |acc, e| acc.saturating_add(e.listings));
        let total_buy_quantity = listing
            .buys
            .iter()
            .fold(0u64, |acc, e| acc.saturating_add(e.quantity));

        let total_sell_tiers = listing.sells.len();
        let total_sell_listings = listing
            .sells
            .iter()
            .fold(0u64, |acc, e| acc.saturating_add(e.listings));
        let total_sell_quantity = listing
            .sells
            .iter()
            .fold(0u64, |acc, e| acc.saturating_add(e.quantity));

        listing.buys.truncate(MAX_TP_LISTING_DEPTH);
        listing.sells.truncate(MAX_TP_LISTING_DEPTH);

        Self {
            id: listing.id,
            total_buy_tiers,
            total_buy_listings,
            total_buy_quantity,
            total_sell_tiers,
            total_sell_listings,
            total_sell_quantity,
            buys: listing.buys,
            sells: listing.sells,
        }
    }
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
    pub charges: Option<u64>,
    #[serde(default)]
    pub binding: Option<String>,
    #[serde(default)]
    pub bound_to: Option<String>,
    #[serde(default)]
    pub upgrades: Vec<u64>,
    #[serde(default)]
    pub infusions: Vec<u64>,
    #[serde(default)]
    pub skin: Option<u64>,
    #[serde(default)]
    pub stats: Option<serde_json::Value>,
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
pub struct CharacterInventoryResponse {
    #[serde(default)]
    pub bags: Vec<Option<CharacterBag>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CharacterCrafting {
    pub discipline: String,
    pub rating: u32,
    #[serde(default)]
    pub active: bool,
}

fn deserialize_null_default<'de, D, T>(deserializer: D) -> std::result::Result<T, D::Error>
where
    T: Default + Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CharacterEquipment {
    pub id: u64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub slot: String,
    #[serde(default)]
    pub location: Option<String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub upgrades: Vec<u64>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub infusions: Vec<u64>,
    #[serde(default)]
    pub stats: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CharacterEquipmentTab {
    pub tab: u32,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub name: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub is_active: bool,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub equipment: Vec<CharacterEquipment>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BuildSpecialization {
    #[serde(default)]
    pub id: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub traits: Vec<Option<u64>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BuildSkills {
    #[serde(default)]
    pub heal: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub utilities: Vec<Option<u64>>,
    #[serde(default)]
    pub elite: Option<u64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CharacterBuild {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub name: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub profession: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub specializations: Vec<Option<BuildSpecialization>>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub skills: BuildSkills,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub legends: Vec<Option<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CharacterBuildTab {
    pub tab: u32,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub is_active: bool,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub build: CharacterBuild,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpecializationDef {
    pub id: u64,
    pub name: String,
    #[serde(default)]
    pub profession: String,
    #[serde(default)]
    pub elite: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NamedIdDef {
    pub id: u64,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountLegendaryArmoryEntry {
    pub id: u64,
    #[serde(default)]
    pub count: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LegendaryArmoryDef {
    pub id: u64,
    #[serde(default)]
    pub max_count: u32,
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
pub struct WizardsVaultSeason {
    pub title: String,
    #[serde(default)]
    pub start: String,
    #[serde(default)]
    pub end: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WizardsVaultShopListing {
    pub id: u64,
    pub item_id: u64,
    #[serde(default = "default_one")]
    pub item_count: u64,
    #[serde(rename = "type", default)]
    pub listing_type: String,
    #[serde(default)]
    pub cost: u32,
    #[serde(default)]
    pub purchased: Option<u32>,
    #[serde(default)]
    pub purchase_limit: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AchievementGroup {
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub order: u32,
    #[serde(default)]
    pub categories: Vec<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AchievementCategory {
    pub id: u64,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub order: u32,
    #[serde(default)]
    pub achievements: Vec<u64>,
    #[serde(default)]
    pub tomorrow: Vec<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DungeonPathDef {
    pub id: String,
    #[serde(rename = "type", default)]
    pub path_type: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DungeonDef {
    pub id: String,
    #[serde(default)]
    pub paths: Vec<DungeonPathDef>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaidEventDef {
    pub id: String,
    #[serde(rename = "type", default)]
    pub event_type: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaidWingDef {
    pub id: String,
    #[serde(default)]
    pub events: Vec<RaidEventDef>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaidDef {
    pub id: String,
    #[serde(default)]
    pub wings: Vec<RaidWingDef>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MasteryLevelDef {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub instruction: String,
    #[serde(default)]
    pub point_cost: u32,
    #[serde(default)]
    pub exp_cost: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MasteryDef {
    pub id: u64,
    pub name: String,
    #[serde(default)]
    pub requirement: String,
    #[serde(default)]
    pub order: u32,
    #[serde(default)]
    pub region: String,
    #[serde(default)]
    pub levels: Vec<MasteryLevelDef>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountMastery {
    pub id: u64,
    /// 0-indexed highest unlocked tier in `MasteryDef::levels`.
    pub level: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MasteryPointRegionTotal {
    pub region: String,
    #[serde(default)]
    pub spent: u32,
    #[serde(default)]
    pub earned: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountMasteryPoints {
    #[serde(default)]
    pub totals: Vec<MasteryPointRegionTotal>,
    #[serde(default)]
    pub unlocked: Vec<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommerceTransaction {
    pub id: u64,
    pub item_id: u64,
    pub price: u64,
    pub quantity: u64,
    pub created: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purchased: Option<String>,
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
    #[serde(default)]
    pub repeated: Option<u32>,
    #[serde(default)]
    pub unlocked: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AchievementTier {
    #[serde(default)]
    pub count: u64,
    #[serde(default)]
    pub points: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AchievementReward {
    #[serde(rename = "type", default)]
    pub reward_type: String,
    #[serde(default)]
    pub id: Option<u64>,
    #[serde(default)]
    pub count: Option<u64>,
    #[serde(default)]
    pub region: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AchievementBit {
    #[serde(rename = "type", default)]
    pub bit_type: String,
    #[serde(default)]
    pub id: Option<u64>,
    #[serde(default)]
    pub text: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AchievementDef {
    pub id: u64,
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub requirement: String,
    #[serde(default)]
    pub locked_text: String,
    #[serde(rename = "type", default)]
    pub achievement_type: String,
    #[serde(default)]
    pub flags: Vec<String>,
    #[serde(default)]
    pub tiers: Vec<AchievementTier>,
    #[serde(default)]
    pub prerequisites: Vec<u64>,
    #[serde(default)]
    pub rewards: Vec<AchievementReward>,
    #[serde(default)]
    pub bits: Vec<AchievementBit>,
    #[serde(default)]
    pub point_cap: Option<i64>,
}

#[derive(Debug, Default)]
struct AchievementResolutionContext {
    items: HashMap<u64, ItemInfo>,
    skins: HashMap<u64, String>,
    minis: HashMap<u64, String>,
    titles: HashMap<u64, String>,
    prereq_defs: HashMap<u64, AchievementDef>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MasteryPointIndexReward {
    #[serde(default)]
    id: Option<u64>,
    region: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MasteryPointIndexEntry {
    achievement_id: u64,
    rewards: Vec<MasteryPointIndexReward>,
    #[serde(default)]
    category_id: Option<u64>,
    #[serde(default)]
    category_name: Option<String>,
    #[serde(default)]
    group_id: Option<String>,
    #[serde(default)]
    group_name: Option<String>,
    #[serde(default)]
    group_order: u32,
    #[serde(default)]
    category_order: u32,
    #[serde(default)]
    achievement_order: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MasteryPointIndex {
    #[serde(default)]
    available_regions: Vec<String>,
    #[serde(default)]
    entries: Vec<MasteryPointIndexEntry>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MasterySourceTypeFilter {
    All,
    Insights,
    Achievements,
}

impl MasterySourceTypeFilter {
    fn parse(raw: Option<&str>) -> Result<Self> {
        let Some(trimmed) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(Self::All);
        };
        match trimmed.to_ascii_lowercase().as_str() {
            "all" => Ok(Self::All),
            "insights" | "insight" => Ok(Self::Insights),
            "achievements" | "achievement" => Ok(Self::Achievements),
            _ => Err(CoreError::Other(format!(
                "Unsupported source_type '{trimmed}'. Supported: all, insights, achievements."
            ))),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Insights => "insights",
            Self::Achievements => "achievements",
        }
    }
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OwnedItemQueryResult {
    pub query: String,
    pub match_count: usize,
    pub matches: Vec<OwnedItemMatch>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AchievementQueryResult {
    pub query: String,
    pub match_count: usize,
    pub matches: Vec<serde_json::Value>,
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
            mastery_index_lock: Arc::new(Mutex::new(())),
            base_url: base_url.into().trim_end_matches('/').to_string(),
            #[cfg(test)]
            mock_responder: None,
        })
    }

    #[cfg(test)]
    fn with_mock_responder<F>(cache: CacheStore, responder: F) -> Result<Self>
    where
        F: Fn(&str) -> Result<serde_json::Value> + Send + Sync + 'static,
    {
        let mut client = Self::new(cache)?;
        client.mock_responder = Some(Arc::new(responder));
        Ok(client)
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
        #[cfg(test)]
        if let Some(ref responder) = self.mock_responder {
            let val = responder(path)?;
            return Ok(serde_json::from_value(val)?);
        }

        self.acquire_rate_limit().await;
        let url = format!("{}{path}", self.base_url);
        let mut req = self.http.get(&url);
        if let Some(key) = api_key {
            req = req.bearer_auth(key.trim());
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

    async fn get_cached_auth_json<T: Serialize + DeserializeOwned>(
        &self,
        namespace: &str,
        cache_key: &str,
        path: &str,
        api_key: &str,
        ttl_secs: i64,
        force_refresh: bool,
    ) -> Result<T> {
        let api_key = api_key.trim();
        if !force_refresh {
            match self.cache.get_json::<T>(namespace, cache_key).await {
                Ok(Some(cached)) => return Ok(cached),
                Ok(None) => {}
                Err(err) => {
                    tracing::warn!(
                        namespace,
                        endpoint = path,
                        error = %err,
                        "Failed to read authenticated response from SQLite cache; falling back to live GW2 API"
                    );
                }
            }
        }

        let fetched: T = self.get_json(path, Some(api_key)).await?;
        if let Err(err) = self
            .cache
            .set_json(namespace, cache_key, &fetched, ttl_secs)
            .await
        {
            tracing::warn!(
                namespace,
                endpoint = path,
                error = %err,
                "Failed to write authenticated response to SQLite cache"
            );
        }
        Ok(fetched)
    }

    async fn get_account_json<T: Serialize + DeserializeOwned>(
        &self,
        path: &str,
        api_key: &str,
        force_refresh: bool,
    ) -> Result<T> {
        let cache_key = account_cache_key(api_key, path);
        self.get_cached_auth_json(
            ACCOUNT_CACHE_NAMESPACE,
            &cache_key,
            path,
            api_key,
            ACCOUNT_CACHE_TTL_SECS,
            force_refresh,
        )
        .await
    }

    async fn get_cached_static_json<T: Serialize + DeserializeOwned>(
        &self,
        cache_key: &str,
        path: &str,
        ttl_secs: i64,
        force_refresh: bool,
    ) -> Result<T> {
        if !force_refresh {
            match self.cache.get_json::<T>("static", cache_key).await {
                Ok(Some(cached)) => return Ok(cached),
                Ok(None) => {}
                Err(err) => {
                    tracing::warn!(
                        endpoint = path,
                        error = %err,
                        "Failed to read static response from SQLite cache; falling back to live GW2 API"
                    );
                }
            }
        }

        let fetched: T = self.get_json(path, None).await?;
        if let Err(err) = self
            .cache
            .set_json("static", cache_key, &fetched, ttl_secs)
            .await
        {
            tracing::warn!(
                endpoint = path,
                error = %err,
                "Failed to write static response to SQLite cache"
            );
        }
        Ok(fetched)
    }

    async fn get_achievement_defs_by_ids(
        &self,
        ids: &[u64],
    ) -> Result<HashMap<u64, AchievementDef>> {
        let mut seen = HashSet::new();
        let unique: Vec<u64> = ids.iter().copied().filter(|id| seen.insert(*id)).collect();
        if unique.is_empty() {
            return Ok(HashMap::new());
        }

        let keys: Vec<String> = unique.iter().map(u64::to_string).collect();
        let mut map: HashMap<u64, AchievementDef> = match self
            .cache
            .get_json_many::<AchievementDef>(ACHIEVEMENT_DEF_CACHE_NS, &keys)
            .await
        {
            Ok(cached) => cached.into_values().map(|d| (d.id, d)).collect(),
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "Failed to batch-read achievement definitions from SQLite cache; fetching live"
                );
                HashMap::new()
            }
        };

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
                .get_json::<Vec<AchievementDef>>(&format!("/achievements?ids={ids_param}"), None)
                .await
            {
                Ok(fetched) => {
                    let cache_entries: Vec<(String, &AchievementDef)> = fetched
                        .iter()
                        .map(|d| (d.id.to_string(), d))
                        .collect();
                    if let Err(err) = self
                        .cache
                        .set_json_many(
                            ACHIEVEMENT_DEF_CACHE_NS,
                            &cache_entries,
                            STATIC_DEF_TTL_SECS * 7,
                        )
                        .await
                    {
                        tracing::warn!(
                            error = %err,
                            "Failed to batch-write achievement definitions to SQLite cache"
                        );
                    }
                    for d in fetched {
                        map.insert(d.id, d);
                    }
                }
                Err(CoreError::ApiError { status: 404, .. }) => {}
                Err(e) => return Err(e),
            }
        }

        Ok(map)
    }

    async fn get_all_achievement_groups(&self) -> Result<Vec<AchievementGroup>> {
        let ttl = ACHIEVEMENT_CATALOG_TTL_SECS.min(secs_until_next_utc_midnight(Utc::now()));
        self.get_cached_static_json(
            "achievement_groups_all",
            "/achievements/groups?ids=all",
            ttl,
            false,
        )
        .await
    }

    async fn get_all_achievement_categories(&self) -> Result<Vec<AchievementCategory>> {
        let ttl = ACHIEVEMENT_CATALOG_TTL_SECS.min(secs_until_next_utc_midnight(Utc::now()));
        match self
            .cache
            .get_json::<Vec<AchievementCategory>>("static", "achievement_categories_all")
            .await
        {
            Ok(Some(cached)) => return Ok(cached),
            Ok(None) => {}
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "Failed to read achievement categories catalog from SQLite cache; fetching live"
                );
            }
        }

        let ids: Vec<u64> = self.get_json("/achievements/categories", None).await?;
        let mut categories = Vec::with_capacity(ids.len());
        for chunk in ids.chunks(200) {
            let ids_param = chunk
                .iter()
                .map(u64::to_string)
                .collect::<Vec<_>>()
                .join(",");
            match self
                .get_json::<Vec<AchievementCategory>>(
                    &format!("/achievements/categories?ids={ids_param}"),
                    None,
                )
                .await
            {
                Ok(fetched) => categories.extend(fetched),
                Err(CoreError::ApiError { status: 404, .. }) => {}
                Err(e) => return Err(e),
            }
        }

        if let Err(err) = self
            .cache
            .set_json("static", "achievement_categories_all", &categories, ttl)
            .await
        {
            tracing::warn!(
                error = %err,
                "Failed to write achievement categories catalog to SQLite cache"
            );
        }
        Ok(categories)
    }

    async fn get_mastery_point_sources_index(&self) -> Result<MasteryPointIndex> {
        match self
            .cache
            .get_json::<MasteryPointIndex>("static", MASTERY_POINT_INDEX_CACHE_KEY)
            .await
        {
            Ok(Some(cached)) => return Ok(cached),
            Ok(None) => {}
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "Failed to read mastery point sources index from SQLite cache; rebuilding"
                );
            }
        }

        // Single-flight lock prevents cold-start thundering herd / rate-limit amplification
        // when concurrent requests arrive in Streamable HTTP mode.
        let _guard = self.mastery_index_lock.lock().await;
        if let Ok(Some(cached)) = self
            .cache
            .get_json::<MasteryPointIndex>("static", MASTERY_POINT_INDEX_CACHE_KEY)
            .await
        {
            return Ok(cached);
        }

        let (groups, categories) = tokio::try_join!(
            self.get_all_achievement_groups(),
            self.get_all_achievement_categories(),
        )?;

        struct CategoryPlacement {
            category_id: u64,
            category_name: String,
            group_id: Option<String>,
            group_name: Option<String>,
            group_order: u32,
            category_order: u32,
            achievement_order: usize,
        }

        let cat_by_id: HashMap<u64, &AchievementCategory> =
            categories.iter().map(|c| (c.id, c)).collect();

        let mut sorted_groups = groups;
        sorted_groups.sort_by(|a, b| {
            a.order
                .cmp(&b.order)
                .then_with(|| a.name.cmp(&b.name))
                .then_with(|| a.id.cmp(&b.id))
        });

        let mut assigned_cat_ids: HashSet<u64> = HashSet::new();
        let mut placements: HashMap<u64, CategoryPlacement> = HashMap::new();
        let mut all_ids: Vec<u64> = Vec::new();

        for grp in &sorted_groups {
            let mut grp_cats: Vec<&AchievementCategory> = grp
                .categories
                .iter()
                .filter_map(|cid| cat_by_id.get(cid).copied())
                .collect();
            grp_cats.sort_by(|a, b| a.order.cmp(&b.order).then_with(|| a.id.cmp(&b.id)));

            for cat in grp_cats {
                assigned_cat_ids.insert(cat.id);
                for (ach_idx, &ach_id) in cat.achievements.iter().enumerate() {
                    if let std::collections::hash_map::Entry::Vacant(slot) =
                        placements.entry(ach_id)
                    {
                        slot.insert(CategoryPlacement {
                            category_id: cat.id,
                            category_name: cat.name.clone(),
                            group_id: Some(grp.id.clone()),
                            group_name: Some(grp.name.clone()),
                            group_order: grp.order,
                            category_order: cat.order,
                            achievement_order: ach_idx,
                        });
                        all_ids.push(ach_id);
                    }
                }
            }
        }

        // Include any ungrouped categories as well so no mastery point source is missed.
        let mut ungrouped_cats: Vec<&AchievementCategory> = categories
            .iter()
            .filter(|c| !assigned_cat_ids.contains(&c.id))
            .collect();
        ungrouped_cats.sort_by(|a, b| a.order.cmp(&b.order).then_with(|| a.id.cmp(&b.id)));
        for cat in ungrouped_cats {
            for (ach_idx, &ach_id) in cat.achievements.iter().enumerate() {
                if let std::collections::hash_map::Entry::Vacant(slot) = placements.entry(ach_id) {
                    slot.insert(CategoryPlacement {
                        category_id: cat.id,
                        category_name: cat.name.clone(),
                        group_id: None,
                        group_name: None,
                        group_order: u32::MAX,
                        category_order: cat.order,
                        achievement_order: ach_idx,
                    });
                    all_ids.push(ach_id);
                }
            }
        }

        let keys: Vec<String> = all_ids.iter().map(u64::to_string).collect();
        let cached_defs: HashMap<u64, AchievementDef> = match self
            .cache
            .get_json_many::<AchievementDef>(ACHIEVEMENT_DEF_CACHE_NS, &keys)
            .await
        {
            Ok(cached) => cached.into_values().map(|d| (d.id, d)).collect(),
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "Failed to batch-read achievement definitions while building mastery index; fetching live"
                );
                HashMap::new()
            }
        };

        let missing_ids: Vec<u64> = all_ids
            .iter()
            .copied()
            .filter(|id| !cached_defs.contains_key(id))
            .collect();

        let mut newly_fetched_mastery_defs: Vec<AchievementDef> = Vec::new();
        let mut mastery_defs: HashMap<u64, AchievementDef> = cached_defs
            .into_iter()
            .filter(|(_, d)| has_mastery_point_reward(d))
            .collect();

        if !missing_ids.is_empty() {
            let semaphore = Arc::new(Semaphore::new(MASTERY_INDEX_FETCH_CONCURRENCY));
            let mut join_set: JoinSet<Result<Vec<AchievementDef>>> = JoinSet::new();

            for chunk in missing_ids.chunks(200) {
                let ids_param = chunk
                    .iter()
                    .map(u64::to_string)
                    .collect::<Vec<_>>()
                    .join(",");
                let client = self.clone();
                let sem = Arc::clone(&semaphore);
                join_set.spawn(async move {
                    let _permit = sem
                        .acquire_owned()
                        .await
                        .map_err(|e| CoreError::Other(format!("Semaphore closed: {e}")))?;
                    match client
                        .get_json::<Vec<AchievementDef>>(&format!("/achievements?ids={ids_param}"), None)
                        .await
                    {
                        Ok(fetched) => Ok(fetched),
                        Err(CoreError::ApiError { status: 404, .. }) => Ok(Vec::new()),
                        Err(e) => Err(e),
                    }
                });
            }

            while let Some(joined) = join_set.join_next().await {
                let batch = match joined {
                    Ok(Ok(defs)) => defs,
                    Ok(Err(e)) => {
                        join_set.abort_all();
                        return Err(e);
                    }
                    Err(e) => {
                        join_set.abort_all();
                        return Err(CoreError::Other(format!(
                            "Failed to join mastery index fetch task: {e}"
                        )));
                    }
                };
                for def in batch {
                    if has_mastery_point_reward(&def) {
                        newly_fetched_mastery_defs.push(def.clone());
                        mastery_defs.insert(def.id, def);
                    }
                }
            }
        }

        if !newly_fetched_mastery_defs.is_empty() {
            let cache_entries: Vec<(String, &AchievementDef)> = newly_fetched_mastery_defs
                .iter()
                .map(|d| (d.id.to_string(), d))
                .collect();
            if let Err(err) = self
                .cache
                .set_json_many(
                    ACHIEVEMENT_DEF_CACHE_NS,
                    &cache_entries,
                    STATIC_DEF_TTL_SECS * 7,
                )
                .await
            {
                tracing::warn!(
                    error = %err,
                    "Failed to batch-write mastery achievement definitions to SQLite cache"
                );
            }
        }

        let mut regions_set: BTreeSet<String> = BTreeSet::new();
        let mut entries: Vec<MasteryPointIndexEntry> = Vec::with_capacity(mastery_defs.len());

        for (ach_id, def) in mastery_defs {
            let rewards: Vec<MasteryPointIndexReward> = def
                .rewards
                .iter()
                .filter(|r| r.reward_type == "Mastery")
                .filter_map(|r| {
                    let region = r.region.as_deref()?.trim();
                    if region.is_empty() {
                        return None;
                    }
                    regions_set.insert(region.to_string());
                    Some(MasteryPointIndexReward {
                        id: r.id,
                        region: region.to_string(),
                    })
                })
                .collect();
            if rewards.is_empty() {
                continue;
            }
            let placement = placements.get(&ach_id);
            entries.push(MasteryPointIndexEntry {
                achievement_id: ach_id,
                rewards,
                category_id: placement.map(|p| p.category_id),
                category_name: placement.map(|p| p.category_name.clone()),
                group_id: placement.and_then(|p| p.group_id.clone()),
                group_name: placement.and_then(|p| p.group_name.clone()),
                group_order: placement.map(|p| p.group_order).unwrap_or(u32::MAX),
                category_order: placement.map(|p| p.category_order).unwrap_or(u32::MAX),
                achievement_order: placement.map(|p| p.achievement_order).unwrap_or(usize::MAX),
            });
        }

        entries.sort_by(|a, b| {
            a.group_order
                .cmp(&b.group_order)
                .then_with(|| a.category_order.cmp(&b.category_order))
                .then_with(|| a.category_id.cmp(&b.category_id))
                .then_with(|| a.achievement_order.cmp(&b.achievement_order))
                .then_with(|| a.achievement_id.cmp(&b.achievement_id))
        });

        let index = MasteryPointIndex {
            available_regions: regions_set.into_iter().collect(),
            entries,
        };

        if let Err(err) = self
            .cache
            .set_json(
                "static",
                MASTERY_POINT_INDEX_CACHE_KEY,
                &index,
                STATIC_DEF_TTL_SECS,
            )
            .await
        {
            tracing::warn!(
                error = %err,
                "Failed to write mastery point sources index to SQLite cache"
            );
        }

        Ok(index)
    }

    async fn resolve_achievement_context(
        &self,
        targets: &[(&AchievementDef, Option<&AccountAchievement>)],
        known_defs: &HashMap<u64, AchievementDef>,
        include_bits: bool,
    ) -> AchievementResolutionContext {
        let mut item_ids = Vec::new();
        let mut skin_ids = Vec::new();
        let mut mini_ids = Vec::new();
        let mut title_ids = Vec::new();
        let mut missing_prereq_ids = Vec::new();

        for &(def, prog) in targets {
            if should_include_bits(def, prog, include_bits) {
                for bit in &def.bits {
                    if let Some(id) = bit.id {
                        match bit.bit_type.as_str() {
                            "Item" => item_ids.push(id),
                            "Skin" => skin_ids.push(id),
                            "Minipet" => mini_ids.push(id),
                            _ => {}
                        }
                    }
                }
            }

            for reward in &def.rewards {
                if let Some(id) = reward.id {
                    match reward.reward_type.as_str() {
                        "Item" => item_ids.push(id),
                        "Title" => title_ids.push(id),
                        _ => {}
                    }
                }
            }

            for &prereq_id in &def.prerequisites {
                if !known_defs.contains_key(&prereq_id) {
                    missing_prereq_ids.push(prereq_id);
                }
            }
        }

        let (items, skins, minis, titles, prereq_defs) = tokio::join!(
            async {
                if item_ids.is_empty() {
                    HashMap::new()
                } else {
                    self.get_items_by_ids(&item_ids).await.unwrap_or_else(|err| {
                        tracing::warn!(error = %err, "Failed to resolve achievement item IDs");
                        HashMap::new()
                    })
                }
            },
            async {
                if skin_ids.is_empty() {
                    HashMap::new()
                } else {
                    self.get_named_defs_by_ids("skin_def", "/skins", &skin_ids)
                        .await
                        .unwrap_or_else(|err| {
                            tracing::warn!(error = %err, "Failed to resolve achievement skin IDs");
                            HashMap::new()
                        })
                }
            },
            async {
                if mini_ids.is_empty() {
                    HashMap::new()
                } else {
                    self.get_named_defs_by_ids("mini_def", "/minis", &mini_ids)
                        .await
                        .unwrap_or_else(|err| {
                            tracing::warn!(error = %err, "Failed to resolve achievement mini IDs");
                            HashMap::new()
                        })
                }
            },
            async {
                if title_ids.is_empty() {
                    HashMap::new()
                } else {
                    self.get_named_defs_by_ids("title_def", "/titles", &title_ids)
                        .await
                        .unwrap_or_else(|err| {
                            tracing::warn!(error = %err, "Failed to resolve achievement title IDs");
                            HashMap::new()
                        })
                }
            },
            async {
                if missing_prereq_ids.is_empty() {
                    HashMap::new()
                } else {
                    self.get_achievement_defs_by_ids(&missing_prereq_ids)
                        .await
                        .unwrap_or_else(|err| {
                            tracing::warn!(error = %err, "Failed to resolve achievement prerequisite IDs");
                            HashMap::new()
                        })
                }
            },
        );

        AchievementResolutionContext {
            items,
            skins,
            minis,
            titles,
            prereq_defs,
        }
    }

    async fn get_named_defs_by_ids(
        &self,
        cache_namespace: &str,
        endpoint: &str,
        ids: &[u64],
    ) -> Result<HashMap<u64, String>> {
        let mut seen = HashSet::new();
        let unique: Vec<u64> = ids.iter().copied().filter(|id| seen.insert(*id)).collect();
        if unique.is_empty() {
            return Ok(HashMap::new());
        }

        let keys: Vec<String> = unique.iter().map(u64::to_string).collect();
        let mut map: HashMap<u64, String> = match self
            .cache
            .get_json_many::<NamedIdDef>(cache_namespace, &keys)
            .await
        {
            Ok(cached) => cached.into_values().map(|d| (d.id, d.name)).collect(),
            Err(err) => {
                tracing::warn!(
                    endpoint,
                    error = %err,
                    "Failed to batch-read definitions from SQLite cache; fetching live"
                );
                HashMap::new()
            }
        };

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
                .get_json::<Vec<NamedIdDef>>(&format!("{endpoint}?ids={ids_param}"), None)
                .await
            {
                Ok(fetched) => {
                    let cache_entries: Vec<(String, &NamedIdDef)> = fetched
                        .iter()
                        .map(|d| (d.id.to_string(), d))
                        .collect();
                    if let Err(err) = self
                        .cache
                        .set_json_many(cache_namespace, &cache_entries, STATIC_DEF_TTL_SECS * 7)
                        .await
                    {
                        tracing::warn!(
                            endpoint,
                            error = %err,
                            "Failed to batch-write definitions to SQLite cache"
                        );
                    }
                    for d in fetched {
                        map.insert(d.id, d.name);
                    }
                }
                Err(CoreError::ApiError { status: 404, .. }) => {}
                Err(e) => return Err(e),
            }
        }

        Ok(map)
    }

    async fn fetch_id_checklist(
        &self,
        static_cache_key: &str,
        static_path: &str,
        account_path: &str,
        api_key: &str,
        force_refresh: bool,
    ) -> Result<(Vec<String>, Vec<String>)> {
        tokio::try_join!(
            self.get_cached_static_json::<Vec<String>>(
                static_cache_key,
                static_path,
                STATIC_DEF_TTL_SECS,
                false,
            ),
            self.get_account_json::<Vec<String>>(account_path, api_key, force_refresh),
        )
    }

    pub async fn token_info(&self, api_key: &str) -> Result<TokenInfo> {
        self.token_info_with_refresh(api_key, false).await
    }

    pub async fn token_info_with_refresh(
        &self,
        api_key: &str,
        force_refresh: bool,
    ) -> Result<TokenInfo> {
        let key_tag = short_key_fingerprint(api_key);
        self.get_cached_auth_json(
            "tokeninfo",
            &key_tag,
            "/tokeninfo",
            api_key,
            TOKENINFO_TTL_SECS,
            force_refresh,
        )
        .await
    }

    pub async fn ensure_permission(&self, api_key: &str, scope: &str) -> Result<TokenInfo> {
        self.ensure_permissions(api_key, &[scope], false).await
    }

    pub async fn ensure_permissions(
        &self,
        api_key: &str,
        scopes: &[&str],
        force_refresh: bool,
    ) -> Result<TokenInfo> {
        let info = self.token_info_with_refresh(api_key, force_refresh).await?;
        for scope in scopes {
            if !info.permissions.iter().any(|p| p == scope) {
                return Err(CoreError::MissingPermission((*scope).to_string()));
            }
        }
        Ok(info)
    }

    pub async fn get_account_summary(
        &self,
        api_key: &str,
        force_refresh: bool,
    ) -> Result<serde_json::Value> {
        let token = self
            .ensure_permissions(api_key, &["account"], force_refresh)
            .await?;
        let acct: AccountInfo = self
            .get_account_json("/account", api_key, force_refresh)
            .await?;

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

    pub async fn get_wallet<S: AsRef<str>>(
        &self,
        api_key: &str,
        filters: &[S],
        force_refresh: bool,
    ) -> Result<Vec<serde_json::Value>> {
        self.ensure_permissions(api_key, &["wallet"], force_refresh)
            .await?;
        let (wallet, currencies) = tokio::try_join!(
            self.get_account_json::<Vec<WalletEntry>>("/account/wallet", api_key, force_refresh),
            self.get_currencies_map()
        )?;

        Ok(filter_wallet_entries(&wallet, &currencies, filters))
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

    /// Search bank, material storage, shared inventory, and/or character bags for items matching
    /// each query in `queries`. When `locations` is non-empty, only the ArenaNet endpoints required
    /// for those locations are fetched (`"bank"`, `"materials"`, `"shared"`, `"characters"`,
    /// `"character:<name>"`); otherwise all account storage locations are searched (plus all
    /// characters when `include_characters` is true and the API key has the `characters` scope).
    pub async fn search_owned_items<S: AsRef<str>, L: AsRef<str>>(
        &self,
        api_key: &str,
        queries: &[S],
        include_characters: bool,
        locations: &[L],
        force_refresh: bool,
    ) -> Result<Vec<OwnedItemQueryResult>> {
        let selection = OwnedLocationSelection::parse(locations, include_characters)?;

        if queries.is_empty() {
            return Ok(Vec::new());
        }

        let required_perms: &[&str] = if selection.requires_characters_permission() {
            &["inventories", "characters"]
        } else {
            &["inventories"]
        };
        let token = self
            .ensure_permissions(api_key, required_perms, force_refresh)
            .await?;
        let has_characters = token.permissions.iter().any(|p| p == "characters");
        let fetch_all_characters = selection.all_characters && has_characters;
        let fetch_named_characters = !selection.all_characters && !selection.characters.is_empty();

        // Accumulate item_id -> (location -> count)
        let mut counts: HashMap<u64, BTreeMap<String, u64>> = HashMap::new();

        let bank_fut = async {
            if selection.bank {
                Some(
                    self.get_account_json::<Vec<Option<InventorySlot>>>(
                        "/account/bank",
                        api_key,
                        force_refresh,
                    )
                    .await,
                )
            } else {
                None
            }
        };
        let mats_fut = async {
            if selection.materials {
                Some(
                    self.get_account_json::<Vec<MaterialEntry>>(
                        "/account/materials",
                        api_key,
                        force_refresh,
                    )
                    .await,
                )
            } else {
                None
            }
        };
        let shared_fut = async {
            if selection.shared {
                Some(
                    self.get_account_json::<Vec<Option<InventorySlot>>>(
                        "/account/inventory",
                        api_key,
                        force_refresh,
                    )
                    .await,
                )
            } else {
                None
            }
        };
        let all_chars_fut = async {
            if fetch_all_characters {
                Some(
                    self.get_account_json::<Vec<CharacterFull>>(
                        "/characters?ids=all",
                        api_key,
                        force_refresh,
                    )
                    .await,
                )
            } else {
                None
            }
        };
        let named_chars_fut = async {
            if !fetch_named_characters {
                return Ok::<Vec<(String, CharacterInventoryResponse)>, CoreError>(Vec::new());
            }
            let mut set = tokio::task::JoinSet::new();
            for name in &selection.characters {
                let client = self.clone();
                let api_key = api_key.to_string();
                let name = name.clone();
                set.spawn(async move {
                    let encoded = encode_path_segment(&name);
                    let path = format!("/characters/{encoded}/inventory");
                    let inv: CharacterInventoryResponse = client
                        .get_account_json(&path, &api_key, force_refresh)
                        .await
                        .map_err(|err| match err {
                            CoreError::ApiError { status: 404, .. } => CoreError::NotFound(format!(
                                "Character '{name}' not found (call list_characters to check exact character names)."
                            )),
                            other => other,
                        })?;
                    Ok::<(String, CharacterInventoryResponse), CoreError>((name, inv))
                });
            }
            let mut results = Vec::with_capacity(selection.characters.len());
            while let Some(joined) = set.join_next().await {
                match joined {
                    Ok(Ok(pair)) => results.push(pair),
                    Ok(Err(err)) => return Err(err),
                    Err(join_err) => {
                        return Err(CoreError::Other(format!(
                            "Character inventory fetch task failed: {join_err}"
                        )));
                    }
                }
            }
            Ok(results)
        };

        let (bank_res, mats_res, shared_res, all_chars_res, named_chars_res) = tokio::join!(
            bank_fut,
            mats_fut,
            shared_fut,
            all_chars_fut,
            named_chars_fut,
        );

        let named_chars = named_chars_res?;

        if let Some(res) = bank_res {
            match res {
                Ok(bank) => {
                    for slot in bank.into_iter().flatten() {
                        *counts
                            .entry(slot.id)
                            .or_default()
                            .entry("Bank".to_string())
                            .or_insert(0) += slot.count;
                    }
                }
                Err(err) => {
                    tracing::warn!(error = %err, "Failed to fetch /account/bank during search_owned_items");
                }
            }
        }
        if let Some(res) = mats_res {
            match res {
                Ok(mats) => {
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
                Err(err) => {
                    tracing::warn!(error = %err, "Failed to fetch /account/materials during search_owned_items");
                }
            }
        }
        if let Some(res) = shared_res {
            match res {
                Ok(shared) => {
                    for slot in shared.into_iter().flatten() {
                        *counts
                            .entry(slot.id)
                            .or_default()
                            .entry("Shared Inventory".to_string())
                            .or_insert(0) += slot.count;
                    }
                }
                Err(err) => {
                    tracing::warn!(error = %err, "Failed to fetch /account/inventory during search_owned_items");
                }
            }
        }
        if let Some(res) = all_chars_res {
            match res {
                Ok(chars) => {
                    for ch in chars {
                        let loc = format!("Character: {}", ch.name);
                        accumulate_character_bags(&mut counts, &loc, ch.bags);
                    }
                }
                Err(err) => {
                    tracing::warn!(error = %err, "Failed to fetch /characters?ids=all during search_owned_items");
                }
            }
        }
        for (name, inv) in named_chars {
            let loc = format!("Character: {name}");
            accumulate_character_bags(&mut counts, &loc, inv.bags);
        }

        let all_numeric: Option<HashSet<u64>> = queries
            .iter()
            .map(|q| q.as_ref().trim().parse::<u64>().ok())
            .collect();
        let ids_to_resolve: Vec<u64> = match &all_numeric {
            Some(target_ids) => counts
                .keys()
                .copied()
                .filter(|id| target_ids.contains(id))
                .collect(),
            None => counts.keys().copied().collect(),
        };
        let items_map = self.get_items_by_ids(&ids_to_resolve).await?;

        Ok(match_owned_items_batch(&counts, &items_map, queries))
    }

    pub async fn list_characters(
        &self,
        api_key: &str,
        force_refresh: bool,
    ) -> Result<Vec<serde_json::Value>> {
        self.ensure_permissions(api_key, &["characters"], force_refresh)
            .await?;
        let chars: Vec<CharacterFull> = self
            .get_account_json("/characters?ids=all", api_key, force_refresh)
            .await?;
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
        include_tabs: bool,
        force_refresh: bool,
    ) -> Result<serde_json::Value> {
        let trimmed_name = character_name.trim();
        if trimmed_name.is_empty() || trimmed_name == "." || trimmed_name == ".." {
            return Err(CoreError::Other(
                "character_name must not be empty or a dot path segment.".to_string(),
            ));
        }

        let token = self
            .ensure_permissions(api_key, &["characters"], force_refresh)
            .await?;
        let encoded = encode_path_segment(trimmed_name);

        let has_builds_scope = token.permissions.iter().any(|p| p == "builds");
        let has_inventories_scope = token.permissions.iter().any(|p| p == "inventories");
        let fetch_equipment_tabs = include_tabs && (has_builds_scope || has_inventories_scope);
        let fetch_build_tabs = include_tabs && has_builds_scope;

        let char_path = format!("/characters/{encoded}");
        let eq_path = format!("/characters/{encoded}/equipmenttabs?tabs=all");
        let build_path = format!("/characters/{encoded}/buildtabs?tabs=all");

        let ch_fut = self.get_account_json::<CharacterFull>(&char_path, api_key, force_refresh);
        let eq_fut = async {
            if fetch_equipment_tabs {
                Some(
                    self.get_account_json::<Vec<CharacterEquipmentTab>>(
                        &eq_path,
                        api_key,
                        force_refresh,
                    )
                    .await,
                )
            } else {
                None
            }
        };
        let build_fut = async {
            if fetch_build_tabs {
                Some(
                    self.get_account_json::<Vec<CharacterBuildTab>>(
                        &build_path,
                        api_key,
                        force_refresh,
                    )
                    .await,
                )
            } else {
                None
            }
        };

        let (ch_res, eq_res_opt, build_res_opt) = tokio::join!(ch_fut, eq_fut, build_fut);
        let ch = ch_res?;

        let mut equipment_tabs_raw: Option<Vec<CharacterEquipmentTab>> = None;
        let mut build_tabs_raw: Option<Vec<CharacterBuildTab>> = None;
        let mut tabs_note: Option<String> = None;
        let mut equipment_tabs_note: Option<String> = None;
        let mut build_tabs_note: Option<String> = None;

        if include_tabs {
            if let Some(eq_res) = eq_res_opt {
                match eq_res {
                    Ok(mut tabs) => {
                        tabs.sort_by_key(|t| t.tab);
                        equipment_tabs_raw = Some(tabs);
                    }
                    Err(err) => {
                        tracing::warn!(
                            character = trimmed_name,
                            error = %err,
                            "Failed to fetch character equipment tabs"
                        );
                        equipment_tabs_note =
                            Some(format!("Could not load equipment tabs: {err}"));
                    }
                }
            }
            if let Some(build_res) = build_res_opt {
                match build_res {
                    Ok(mut tabs) => {
                        tabs.sort_by_key(|t| t.tab);
                        build_tabs_raw = Some(tabs);
                    }
                    Err(err) => {
                        tracing::warn!(
                            character = trimmed_name,
                            error = %err,
                            "Failed to fetch character build tabs"
                        );
                        build_tabs_note = Some(format!("Could not load build tabs: {err}"));
                    }
                }
            }

            if !fetch_equipment_tabs && !fetch_build_tabs {
                tabs_note = Some(
                    "API key is missing the 'builds' (or 'inventories' for equipment_tabs) permission required to fetch equipment_tabs and build_tabs."
                        .to_string(),
                );
            } else if !fetch_build_tabs {
                build_tabs_note = Some(
                    "API key is missing the 'builds' permission required to fetch build_tabs."
                        .to_string(),
                );
            }
        }

        let mut item_ids: Vec<u64> = Vec::new();
        for eq in &ch.equipment {
            item_ids.push(eq.id);
            item_ids.extend(&eq.upgrades);
            item_ids.extend(&eq.infusions);
        }
        if let Some(ref tabs) = equipment_tabs_raw {
            for tab in tabs {
                for eq in &tab.equipment {
                    item_ids.push(eq.id);
                    item_ids.extend(&eq.upgrades);
                    item_ids.extend(&eq.infusions);
                }
            }
        }

        let mut trait_ids: Vec<u64> = Vec::new();
        let mut skill_ids: Vec<u64> = Vec::new();
        let mut need_spec_defs = false;
        if let Some(ref tabs) = build_tabs_raw {
            for tab in tabs {
                for spec in tab.build.specializations.iter().flatten() {
                    if spec.id.is_some() {
                        need_spec_defs = true;
                    }
                    trait_ids.extend(spec.traits.iter().flatten().copied());
                }
                if let Some(id) = tab.build.skills.heal {
                    skill_ids.push(id);
                }
                skill_ids.extend(tab.build.skills.utilities.iter().flatten().copied());
                if let Some(id) = tab.build.skills.elite {
                    skill_ids.push(id);
                }
            }
        }

        let items_fut = self.get_items_by_ids(&item_ids);
        let specs_fut = async {
            if need_spec_defs {
                self.get_cached_static_json::<Vec<SpecializationDef>>(
                    "specializations_all",
                    "/specializations?ids=all",
                    STATIC_DEF_TTL_SECS,
                    false,
                )
                .await
            } else {
                Ok(Vec::new())
            }
        };
        let traits_fut = self.get_named_defs_by_ids("trait_def", "/traits", &trait_ids);
        let skills_fut = self.get_named_defs_by_ids("skill_def", "/skills", &skill_ids);

        let (items_res, specs_res, traits_res, skills_res) =
            tokio::join!(items_fut, specs_fut, traits_fut, skills_fut);
        let items_map = items_res?;
        let mut build_def_errors: Vec<String> = Vec::new();
        let specs_map: HashMap<u64, SpecializationDef> = match specs_res {
            Ok(defs) => defs.into_iter().map(|s| (s.id, s)).collect(),
            Err(err) => {
                tracing::warn!(error = %err, "Failed to fetch /specializations?ids=all");
                build_def_errors.push(format!("specializations: {err}"));
                HashMap::new()
            }
        };
        let traits_map: HashMap<u64, String> = match traits_res {
            Ok(m) => m,
            Err(err) => {
                tracing::warn!(error = %err, "Failed to fetch trait names for build tabs");
                build_def_errors.push(format!("traits: {err}"));
                HashMap::new()
            }
        };
        let skills_map: HashMap<u64, String> = match skills_res {
            Ok(m) => m,
            Err(err) => {
                tracing::warn!(error = %err, "Failed to fetch skill names for build tabs");
                build_def_errors.push(format!("skills: {err}"));
                HashMap::new()
            }
        };

        let equipment: Vec<serde_json::Value> = ch
            .equipment
            .iter()
            .map(|eq| format_character_equipment_entry(eq, &items_map))
            .collect();

        let mut payload = serde_json::json!({
            "name": ch.name,
            "race": ch.race,
            "profession": ch.profession,
            "level": ch.level,
            "created": ch.created,
            "playtime": format_playtime(ch.age),
            "deaths": ch.deaths,
            "crafting": ch.crafting,
            "equipment": equipment,
        });

        if include_tabs {
            if let Some(tabs) = equipment_tabs_raw {
                let formatted_tabs: Vec<serde_json::Value> = tabs
                    .iter()
                    .map(|tab| {
                        let tab_equipment: Vec<serde_json::Value> = tab
                            .equipment
                            .iter()
                            .map(|eq| format_character_equipment_entry(eq, &items_map))
                            .collect();
                        serde_json::json!({
                            "tab": tab.tab,
                            "name": tab.name,
                            "is_active": tab.is_active,
                            "equipment": tab_equipment,
                        })
                    })
                    .collect();
                payload["equipment_tabs"] = serde_json::Value::Array(formatted_tabs);
            }
            if let Some(tabs) = build_tabs_raw {
                let formatted_builds: Vec<serde_json::Value> = tabs
                    .iter()
                    .map(|tab| {
                        let mut elite_spec: Option<String> = None;
                        let specs: Vec<serde_json::Value> = tab
                            .build
                            .specializations
                            .iter()
                            .flatten()
                            .filter_map(|spec| {
                                let spec_id = spec.id?;
                                let def = specs_map.get(&spec_id);
                                let spec_name = def
                                    .map(|d| d.name.clone())
                                    .unwrap_or_else(|| format!("#{spec_id}"));
                                let is_elite = def.map(|d| d.elite).unwrap_or(false);
                                if is_elite {
                                    elite_spec = Some(spec_name.clone());
                                }
                                let traits: Vec<String> = spec
                                    .traits
                                    .iter()
                                    .flatten()
                                    .map(|tid| {
                                        traits_map
                                            .get(tid)
                                            .cloned()
                                            .unwrap_or_else(|| format!("#{tid}"))
                                    })
                                    .collect();
                                Some(serde_json::json!({
                                    "id": spec_id,
                                    "name": spec_name,
                                    "elite": is_elite,
                                    "traits": traits,
                                }))
                            })
                            .collect();

                        let resolve_skill = |id: Option<u64>| -> Option<String> {
                            id.map(|sid| {
                                skills_map
                                    .get(&sid)
                                    .cloned()
                                    .unwrap_or_else(|| format!("#{sid}"))
                            })
                        };
                        let utilities: Vec<String> = tab
                            .build
                            .skills
                            .utilities
                            .iter()
                            .flatten()
                            .map(|sid| {
                                skills_map
                                    .get(sid)
                                    .cloned()
                                    .unwrap_or_else(|| format!("#{sid}"))
                            })
                            .collect();

                        let mut obj = serde_json::json!({
                            "tab": tab.tab,
                            "is_active": tab.is_active,
                            "name": tab.build.name,
                            "profession": if tab.build.profession.is_empty() {
                                ch.profession.as_str()
                            } else {
                                tab.build.profession.as_str()
                            },
                            "elite_specialization": elite_spec,
                            "specializations": specs,
                            "skills": {
                                "heal": resolve_skill(tab.build.skills.heal),
                                "utilities": utilities,
                                "elite": resolve_skill(tab.build.skills.elite),
                            },
                        });
                        let legends: Vec<&str> = tab
                            .build
                            .legends
                            .iter()
                            .flatten()
                            .map(String::as_str)
                            .collect();
                        if !legends.is_empty() {
                            obj["legends"] = serde_json::json!(legends);
                        }
                        obj
                    })
                    .collect();
                payload["build_tabs"] = serde_json::Value::Array(formatted_builds);
            }
            if let Some(note) = tabs_note {
                payload["tabs_note"] = serde_json::Value::String(note);
            }
            if let Some(note) = equipment_tabs_note {
                payload["equipment_tabs_note"] = serde_json::Value::String(note);
            }
            if let Some(note) = build_tabs_note {
                payload["build_tabs_note"] = serde_json::Value::String(note);
            }
            if !build_def_errors.is_empty() {
                payload["build_defs_note"] = serde_json::Value::String(format!(
                    "Some build names fell back to numeric IDs ({})",
                    build_def_errors.join("; ")
                ));
            }
        }

        Ok(payload)
    }

    /// Inspect every bag and item carried by a specific GW2 character, enriched with item
    /// metadata, material storage deposit status, vendor values, and optional live Trading Post prices.
    pub async fn get_character_inventory(
        &self,
        api_key: &str,
        character_name: &str,
        include_tp_prices: bool,
        item_type_filter: Option<&str>,
        rarity_filter: Option<&str>,
        force_refresh: bool,
    ) -> Result<serde_json::Value> {
        self.ensure_permissions(api_key, &["characters", "inventories"], force_refresh)
            .await?;

        let encoded = encode_path_segment(character_name);
        let inv_path = format!("/characters/{encoded}/inventory");
        let (inv_res, mats_res) = tokio::join!(
            self.get_account_json::<CharacterInventoryResponse>(&inv_path, api_key, force_refresh),
            self.get_account_json::<Vec<MaterialEntry>>(
                "/account/materials",
                api_key,
                force_refresh
            ),
        );
        let inventory = inv_res?;

        let material_storage: Option<HashMap<u64, u64>> = match mats_res {
            Ok(entries) => Some(
                entries
                    .into_iter()
                    .map(|m| (m.id, m.count))
                    .collect::<HashMap<_, _>>(),
            ),
            Err(err) => {
                tracing::warn!(error = %err, "Failed to fetch /account/materials for character inventory; continuing without material storage status");
                None
            }
        };

        let mut all_ids: Vec<u64> = Vec::new();
        for bag in inventory.bags.iter().flatten() {
            all_ids.push(bag.id);
            for slot in bag.inventory.iter().flatten() {
                all_ids.push(slot.id);
                all_ids.extend(&slot.upgrades);
                all_ids.extend(&slot.infusions);
            }
        }
        let items_map = self.get_items_by_ids(&all_ids).await?;

        let price_map = if include_tp_prices {
            let mut tradable_ids: Vec<u64> = Vec::new();
            for bag in inventory.bags.iter().flatten() {
                for slot in bag.inventory.iter().flatten() {
                    if is_potentially_tradable(slot, items_map.get(&slot.id)) {
                        tradable_ids.push(slot.id);
                    }
                }
            }
            match self.get_tp_prices_map(&tradable_ids).await {
                Ok(map) => map,
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "Failed to fetch Trading Post prices for character inventory; continuing without TP prices"
                    );
                    HashMap::new()
                }
            }
        } else {
            HashMap::new()
        };

        Ok(build_character_inventory_report(
            character_name,
            &inventory.bags,
            &items_map,
            &price_map,
            material_storage.as_ref(),
            include_tp_prices,
            item_type_filter,
            rarity_filter,
        ))
    }

    pub async fn get_wizards_vault(
        &self,
        api_key: &str,
        include_listings: bool,
        listing_type: Option<&str>,
        only_available: bool,
        force_refresh: bool,
    ) -> Result<serde_json::Value> {
        let normalized_listing_type = normalize_wizards_vault_listing_type(listing_type)?;
        let fetch_listings =
            include_listings || normalized_listing_type.is_some() || only_available;

        self.ensure_permissions(api_key, &["progression"], force_refresh)
            .await?;

        let (season, daily, weekly, special, raw_listings) = tokio::join!(
            self.get_cached_static_json::<WizardsVaultSeason>(
                "wizardsvault_season",
                "/wizardsvault",
                WIZARDS_VAULT_SEASON_TTL_SECS,
                false,
            ),
            self.get_account_json::<WizardsVaultListing>(
                "/account/wizardsvault/daily",
                api_key,
                force_refresh
            ),
            self.get_account_json::<WizardsVaultListing>(
                "/account/wizardsvault/weekly",
                api_key,
                force_refresh
            ),
            self.get_account_json::<WizardsVaultListing>(
                "/account/wizardsvault/special",
                api_key,
                force_refresh
            ),
            async {
                if fetch_listings {
                    Some(
                        self.get_account_json::<Vec<WizardsVaultShopListing>>(
                            "/account/wizardsvault/listings",
                            api_key,
                            force_refresh,
                        )
                        .await,
                    )
                } else {
                    None
                }
            }
        );

        let mut errors = serde_json::Map::new();
        let mut first_account_err: Option<CoreError> = None;
        let mut succeeded_account_sections = 0usize;

        let season = match season {
            Ok(v) => Some(v),
            Err(err) => {
                tracing::warn!(error = %err, "Failed to fetch /wizardsvault season info");
                errors.insert("season".into(), serde_json::Value::String(err.to_string()));
                None
            }
        };
        let daily = match daily {
            Ok(v) => {
                succeeded_account_sections += 1;
                Some(v)
            }
            Err(err) => {
                tracing::warn!(error = %err, "Failed to fetch /account/wizardsvault/daily");
                errors.insert("daily".into(), serde_json::Value::String(err.to_string()));
                if first_account_err.is_none() {
                    first_account_err = Some(err);
                }
                None
            }
        };
        let weekly = match weekly {
            Ok(v) => {
                succeeded_account_sections += 1;
                Some(v)
            }
            Err(err) => {
                tracing::warn!(error = %err, "Failed to fetch /account/wizardsvault/weekly");
                errors.insert("weekly".into(), serde_json::Value::String(err.to_string()));
                if first_account_err.is_none() {
                    first_account_err = Some(err);
                }
                None
            }
        };
        let special = match special {
            Ok(v) => {
                succeeded_account_sections += 1;
                Some(v)
            }
            Err(err) => {
                tracing::warn!(error = %err, "Failed to fetch /account/wizardsvault/special");
                errors.insert("special".into(), serde_json::Value::String(err.to_string()));
                if first_account_err.is_none() {
                    first_account_err = Some(err);
                }
                None
            }
        };

        let mut payload = serde_json::json!({
            "season": season,
            "daily": daily,
            "weekly": weekly,
            "special": special,
        });

        if let Some(listings_res) = raw_listings {
            match listings_res {
                Ok(all_listings) => {
                    succeeded_account_sections += 1;
                    let mut scoped: Vec<WizardsVaultShopListing> = all_listings
                        .into_iter()
                        .filter(|entry| {
                            normalized_listing_type
                                .map(|target| entry.listing_type.eq_ignore_ascii_case(target))
                                .unwrap_or(true)
                        })
                        .collect();

                    scoped.sort_by_key(|entry| {
                        (
                            wizards_vault_listing_type_rank(&entry.listing_type),
                            entry.id,
                        )
                    });

                    let total_in_scope = scoped.len();
                    let mut available_count = 0usize;
                    let mut sold_out_count = 0usize;
                    let mut selected = Vec::new();

                    for entry in scoped {
                        let sold_out = is_vault_listing_sold_out(&entry);
                        if sold_out {
                            sold_out_count += 1;
                        } else {
                            available_count += 1;
                        }
                        if !only_available || !sold_out {
                            selected.push(entry);
                        }
                    }

                    let item_ids: Vec<u64> = selected.iter().map(|e| e.item_id).collect();
                    let items_map = match self.get_items_by_ids(&item_ids).await {
                        Ok(map) => map,
                        Err(err) => {
                            tracing::warn!(
                                error = %err,
                                "Failed to resolve item names for Wizard's Vault listings"
                            );
                            HashMap::new()
                        }
                    };

                    let formatted: Vec<serde_json::Value> = selected
                        .into_iter()
                        .map(|entry| {
                            let item_name = items_map
                                .get(&entry.item_id)
                                .map(|i| i.name.clone())
                                .unwrap_or_else(|| format!("Item #{}", entry.item_id));
                            // Preserve `null` for unlimited items where ArenaNet omits `purchased`.
                            let purchased = match entry.purchase_limit {
                                Some(_) => Some(entry.purchased.unwrap_or(0)),
                                None => entry.purchased,
                            };
                            let remaining = entry
                                .purchase_limit
                                .map(|limit| limit.saturating_sub(entry.purchased.unwrap_or(0)));
                            let sold_out = is_vault_listing_sold_out(&entry);

                            serde_json::json!({
                                "id": entry.id,
                                "item_id": entry.item_id,
                                "item_name": item_name,
                                "item_count": entry.item_count,
                                "type": entry.listing_type,
                                "cost": entry.cost,
                                "purchased": purchased,
                                "purchase_limit": entry.purchase_limit,
                                "remaining": remaining,
                                "sold_out": sold_out,
                            })
                        })
                        .collect();

                    payload["listings_summary"] = serde_json::json!({
                        "listing_type_filter": normalized_listing_type,
                        "only_available": only_available,
                        "total_in_scope": total_in_scope,
                        "available_count": available_count,
                        "sold_out_count": sold_out_count,
                        "returned_count": formatted.len(),
                    });
                    payload["listings"] = serde_json::Value::Array(formatted);
                }
                Err(err) => {
                    tracing::warn!(error = %err, "Failed to fetch /account/wizardsvault/listings");
                    errors.insert("listings".into(), serde_json::Value::String(err.to_string()));
                    if first_account_err.is_none() {
                        first_account_err = Some(err);
                    }
                    payload["listings"] = serde_json::Value::Null;
                }
            }
        }

        if succeeded_account_sections == 0
            && let Some(err) = first_account_err
        {
            return Err(err);
        }

        if !errors.is_empty() {
            payload["errors"] = serde_json::Value::Object(errors);
        }

        Ok(payload)
    }

    async fn fetch_tp_history_page(
        &self,
        base_path: &str,
        page: u32,
        page_size: usize,
        api_key: &str,
        force_refresh: bool,
    ) -> Result<Vec<CommerceTransaction>> {
        let path = format!("{base_path}?page={page}&page_size={page_size}");
        match self
            .get_account_json::<Vec<CommerceTransaction>>(&path, api_key, force_refresh)
            .await
        {
            Ok(txs) => Ok(txs),
            Err(CoreError::ApiError { status, message })
                if status == StatusCode::BAD_REQUEST.as_u16()
                    && page > 0
                    && message.to_ascii_lowercase().contains("page out of range") =>
            {
                Ok(Vec::new())
            }
            Err(e) => Err(e),
        }
    }

    pub async fn get_trading_post_activity(
        &self,
        api_key: &str,
        include_history: bool,
        history_limit: Option<usize>,
        history_page: Option<u32>,
        force_refresh: bool,
    ) -> Result<serde_json::Value> {
        let fetch_history = include_history || history_limit.is_some() || history_page.is_some();
        let limit = history_limit
            .unwrap_or(DEFAULT_TP_HISTORY_LIMIT)
            .clamp(1, MAX_TP_HISTORY_LIMIT);
        let page = history_page.unwrap_or(0);

        self.ensure_permissions(api_key, &["tradingpost"], force_refresh)
            .await?;

        let (buys_res, sells_res, delivery_res, hist_buys_res, hist_sells_res) = tokio::join!(
            self.get_account_json::<Vec<CommerceTransaction>>(
                "/commerce/transactions/current/buys",
                api_key,
                force_refresh
            ),
            self.get_account_json::<Vec<CommerceTransaction>>(
                "/commerce/transactions/current/sells",
                api_key,
                force_refresh
            ),
            self.get_account_json::<CommerceDelivery>("/commerce/delivery", api_key, force_refresh),
            async {
                if fetch_history {
                    Some(
                        self.fetch_tp_history_page(
                            "/commerce/transactions/history/buys",
                            page,
                            limit,
                            api_key,
                            force_refresh,
                        )
                        .await,
                    )
                } else {
                    None
                }
            },
            async {
                if fetch_history {
                    Some(
                        self.fetch_tp_history_page(
                            "/commerce/transactions/history/sells",
                            page,
                            limit,
                            api_key,
                            force_refresh,
                        )
                        .await,
                    )
                } else {
                    None
                }
            },
        );

        let buys = buys_res?;
        let sells = sells_res?;
        let delivery = delivery_res?;
        let history_buys = match hist_buys_res {
            Some(res) => Some(res?),
            None => None,
        };
        let history_sells = match hist_sells_res {
            Some(res) => Some(res?),
            None => None,
        };

        let mut item_ids: Vec<u64> = Vec::new();
        item_ids.extend(buys.iter().take(30).map(|t| t.item_id));
        item_ids.extend(sells.iter().take(30).map(|t| t.item_id));
        item_ids.extend(delivery.items.iter().map(|i| i.id));
        if let Some(ref hbuys) = history_buys {
            item_ids.extend(hbuys.iter().take(limit).map(|t| t.item_id));
        }
        if let Some(ref hsells) = history_sells {
            item_ids.extend(hsells.iter().take(limit).map(|t| t.item_id));
        }
        let items_map = self.get_items_by_ids(&item_ids).await?;

        let map_tx = |txs: Vec<CommerceTransaction>, cap: usize, include_copper: bool| -> Vec<serde_json::Value> {
            txs.into_iter()
                .take(cap)
                .map(|t| {
                    let name = items_map
                        .get(&t.item_id)
                        .map(|i| i.name.clone())
                        .unwrap_or_else(|| format!("#{}", t.item_id));
                    let total_copper = t.price.saturating_mul(t.quantity);
                    let mut entry = serde_json::json!({
                        "item_id": t.item_id,
                        "name": name,
                        "quantity": t.quantity,
                        "unit_price": format_coins_u64(t.price),
                        "total_value": format_coins_u64(total_copper),
                        "created": t.created,
                    });
                    if include_copper {
                        entry["unit_price_copper"] = serde_json::json!(t.price);
                        entry["total_value_copper"] = serde_json::json!(total_copper);
                    }
                    if let Some(purchased) = t.purchased {
                        entry["purchased"] = serde_json::json!(purchased);
                    }
                    entry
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

        let mut payload = serde_json::json!({
            "delivery_box": {
                "coins_copper": delivery.coins,
                "coins_formatted": format_coins_u64(delivery.coins),
                "items": delivery_items,
            },
            "current_buys": map_tx(buys, 30, false),
            "current_sells": map_tx(sells, 30, false),
        });

        if let (Some(hbuys), Some(hsells)) = (history_buys, history_sells) {
            payload["history_page"] = serde_json::json!(page);
            payload["history_limit"] = serde_json::json!(limit);
            payload["history_buys"] = serde_json::json!(map_tx(hbuys, limit, true));
            payload["history_sells"] = serde_json::json!(map_tx(hsells, limit, true));
        }

        Ok(payload)
    }

    async fn fetch_exchange_quote(&self, kind: &str, quantity: u64) -> Result<GemExchangeQuote> {
        let cache_key = format!("{kind}:{quantity}");
        match self
            .cache
            .get_json::<GemExchangeQuote>("tp_exchange", &cache_key)
            .await
        {
            Ok(Some(cached)) => return Ok(cached),
            Ok(None) => {}
            Err(err) => {
                tracing::warn!(
                    cache_key = %cache_key,
                    error = %err,
                    "Failed to read gem exchange quote from SQLite cache; falling back to live GW2 API"
                );
            }
        }

        let path = format!("/commerce/exchange/{kind}?quantity={quantity}");
        let quote: GemExchangeQuote = match self.get_json(&path, None).await {
            Ok(q) => q,
            Err(CoreError::ApiError { status, message })
                if kind == "coins" && status == StatusCode::BAD_REQUEST.as_u16() =>
            {
                return Err(CoreError::ApiError {
                    status,
                    message: format!(
                        "{message} (Hint: coins_copper must be at least the cost of 1 gem; 10,000 copper = 1g.)"
                    ),
                });
            }
            Err(e) => return Err(e),
        };
        if let Err(err) = self
            .cache
            .set_json("tp_exchange", &cache_key, &quote, GEM_EXCHANGE_TTL_SECS)
            .await
        {
            tracing::warn!(
                cache_key = %cache_key,
                error = %err,
                "Failed to write gem exchange quote to SQLite cache"
            );
        }
        Ok(quote)
    }

    pub async fn get_gem_exchange(
        &self,
        coins_copper: Option<u64>,
        gems: Option<u64>,
    ) -> Result<serde_json::Value> {
        if coins_copper == Some(0) {
            return Err(CoreError::Other(
                "coins_copper must be greater than 0 (10000 copper = 1g).".into(),
            ));
        }
        if gems == Some(0) {
            return Err(CoreError::Other("gems must be greater than 0.".into()));
        }

        let (req_coins, req_gems) = match (coins_copper, gems) {
            (None, None) => (
                Some(DEFAULT_GEM_EXCHANGE_COINS_COPPER),
                Some(DEFAULT_GEM_EXCHANGE_GEMS),
            ),
            other => other,
        };

        let (coins_res, gems_res) = tokio::join!(
            async {
                match req_coins {
                    Some(amount) => Some(self.fetch_exchange_quote("coins", amount).await),
                    None => None,
                }
            },
            async {
                match req_gems {
                    Some(amount) => Some(self.fetch_exchange_quote("gems", amount).await),
                    None => None,
                }
            },
        );

        let mut payload = serde_json::Map::new();

        if let (Some(input_coins), Some(res)) = (req_coins, coins_res) {
            let quote = res?;
            let cost_100 = quote.coins_per_gem.saturating_mul(100);
            let cost_400 = quote.coins_per_gem.saturating_mul(400);
            let cost_800 = quote.coins_per_gem.saturating_mul(800);
            payload.insert(
                "coins_to_gems".into(),
                serde_json::json!({
                    "input_coins_copper": input_coins,
                    "input_coins_formatted": format_coins_u64(input_coins),
                    "gems_received": quote.quantity,
                    "coins_per_gem_copper": quote.coins_per_gem,
                    "coins_per_gem_formatted": format_coins_u64(quote.coins_per_gem),
                    "estimated_cost_100_gems_copper": cost_100,
                    "estimated_cost_100_gems_formatted": format_coins_u64(cost_100),
                    "estimated_cost_400_gems_copper": cost_400,
                    "estimated_cost_400_gems_formatted": format_coins_u64(cost_400),
                    "estimated_cost_800_gems_copper": cost_800,
                    "estimated_cost_800_gems_formatted": format_coins_u64(cost_800),
                }),
            );
        }

        if let (Some(input_gems), Some(res)) = (req_gems, gems_res) {
            let quote = res?;
            let payout_100 = quote.coins_per_gem.saturating_mul(100);
            let payout_400 = quote.coins_per_gem.saturating_mul(400);
            let payout_800 = quote.coins_per_gem.saturating_mul(800);
            payload.insert(
                "gems_to_coins".into(),
                serde_json::json!({
                    "input_gems": input_gems,
                    "coins_received_copper": quote.quantity,
                    "coins_received_formatted": format_coins_u64(quote.quantity),
                    "coins_per_gem_copper": quote.coins_per_gem,
                    "coins_per_gem_formatted": format_coins_u64(quote.coins_per_gem),
                    "estimated_payout_100_gems_copper": payout_100,
                    "estimated_payout_100_gems_formatted": format_coins_u64(payout_100),
                    "estimated_payout_400_gems_copper": payout_400,
                    "estimated_payout_400_gems_formatted": format_coins_u64(payout_400),
                    "estimated_payout_800_gems_copper": payout_800,
                    "estimated_payout_800_gems_formatted": format_coins_u64(payout_800),
                }),
            );
        }

        Ok(serde_json::Value::Object(payload))
    }

    async fn get_tp_listings_map(&self, ids: &[u64]) -> Result<HashMap<u64, CachedTpListing>> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }

        let keys: Vec<String> = ids.iter().map(|id| id.to_string()).collect();
        let cached_map = match self
            .cache
            .get_json_many::<CachedTpListing>("tp_listings", &keys)
            .await
        {
            Ok(map) => map,
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "Failed to read TP listings from SQLite cache; falling back to live GW2 API"
                );
                HashMap::new()
            }
        };

        let mut listings_map: HashMap<u64, CachedTpListing> = HashMap::new();
        let mut missing = Vec::new();
        for &id in ids {
            if let Some(cached) = cached_map.get(&id.to_string()) {
                listings_map.insert(id, cached.clone());
            } else {
                missing.push(id);
            }
        }

        for chunk in missing.chunks(50) {
            let ids_param = chunk
                .iter()
                .map(|id| id.to_string())
                .collect::<Vec<_>>()
                .join(",");
            match self
                .get_json::<Vec<TpListing>>(&format!("/commerce/listings?ids={ids_param}"), None)
                .await
            {
                Ok(listings) => {
                    let converted: Vec<CachedTpListing> =
                        listings.into_iter().map(CachedTpListing::from).collect();
                    let cache_entries: Vec<(String, &CachedTpListing)> = converted
                        .iter()
                        .map(|entry| (entry.id.to_string(), entry))
                        .collect();
                    if let Err(err) = self
                        .cache
                        .set_json_many("tp_listings", &cache_entries, TP_PRICE_TTL_SECS)
                        .await
                    {
                        tracing::warn!(
                            error = %err,
                            "Failed to write TP listings to SQLite cache"
                        );
                    }
                    for entry in converted {
                        listings_map.insert(entry.id, entry);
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

        Ok(listings_map)
    }

    pub async fn get_tp_listings(
        &self,
        ids: &[u64],
        depth: usize,
    ) -> Result<Vec<serde_json::Value>> {
        let mut seen = HashSet::new();
        let unique: Vec<u64> = ids
            .iter()
            .copied()
            .filter(|id| seen.insert(*id))
            .collect();

        if unique.is_empty() {
            return Ok(Vec::new());
        }
        if unique.len() > MAX_TP_LISTING_ITEMS {
            return Err(CoreError::Other(format!(
                "Too many items requested ({}); maximum is {MAX_TP_LISTING_ITEMS} per get_tp_listings call.",
                unique.len()
            )));
        }

        let effective_depth = if depth == 0 {
            DEFAULT_TP_LISTING_DEPTH
        } else {
            depth.min(MAX_TP_LISTING_DEPTH)
        };

        let (items_map, listings_map) = tokio::try_join!(
            self.get_items_by_ids(&unique),
            self.get_tp_listings_map(&unique),
        )?;

        let mut out = Vec::with_capacity(unique.len());
        for id in unique {
            let name = items_map
                .get(&id)
                .map(|i| i.name.clone())
                .unwrap_or_else(|| format!("Item #{id}"));

            if let Some(listing) = listings_map.get(&id) {
                let buys = format_listing_side(
                    &listing.buys,
                    listing.total_buy_tiers,
                    listing.total_buy_listings,
                    listing.total_buy_quantity,
                    effective_depth,
                );
                let sells = format_listing_side(
                    &listing.sells,
                    listing.total_sell_tiers,
                    listing.total_sell_listings,
                    listing.total_sell_quantity,
                    effective_depth,
                );

                let mut entry = serde_json::json!({
                    "item_id": id,
                    "name": name,
                    "depth": effective_depth,
                    "buys": buys,
                    "sells": sells,
                });

                let best_buy = listing.buys.first().map(|e| e.unit_price);
                let best_sell = listing.sells.first().map(|e| e.unit_price);
                if let Some(buy_price) = best_buy {
                    entry["highest_buy_copper"] = serde_json::json!(buy_price);
                    entry["highest_buy"] = serde_json::json!(format_coins_u64(buy_price));
                }
                if let Some(sell_price) = best_sell {
                    entry["lowest_sell_copper"] = serde_json::json!(sell_price);
                    entry["lowest_sell"] = serde_json::json!(format_coins_u64(sell_price));
                }
                if let (Some(buy_price), Some(sell_price)) = (best_buy, best_sell) {
                    let spread = (sell_price.min(i64::MAX as u64) as i64)
                        - (buy_price.min(i64::MAX as u64) as i64);
                    let profit_after_tax = (sell_price as f64 * 0.85).round() as i64
                        - (buy_price.min(i64::MAX as u64) as i64);
                    entry["spread_copper"] = serde_json::json!(spread);
                    entry["spread"] = serde_json::json!(format_coins(spread));
                    entry["flip_profit_after_15pct_tax_copper"] =
                        serde_json::json!(profit_after_tax);
                    entry["flip_profit_after_15pct_tax"] =
                        serde_json::json!(format_coins(profit_after_tax));
                }

                out.push(entry);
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

    async fn get_tp_prices_map(&self, ids: &[u64]) -> Result<HashMap<u64, TpPrice>> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }

        let unique: Vec<u64> = ids
            .iter()
            .copied()
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();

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

        Ok(price_map)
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

        let (items_map, price_map) = tokio::try_join!(
            self.get_items_by_ids(&unique),
            self.get_tp_prices_map(&unique),
        )?;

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

    /// Check account unlocks for dyes, minis, mounts, gliders, titles, outfits, novelties, or skins.
    pub async fn check_unlocks(
        &self,
        api_key: &str,
        category: &str,
        query: Option<&str>,
        force_refresh: bool,
    ) -> Result<serde_json::Value> {
        self.ensure_permissions(api_key, &["unlocks"], force_refresh)
            .await?;
        let cat = category.trim().to_lowercase();
        let needle = query.map(|q| q.trim().to_lowercase()).filter(|q| !q.is_empty());

        match cat.as_str() {
            "mounts" => {
                let unlocked: Vec<String> = self
                    .get_account_json("/account/mounts/types", api_key, force_refresh)
                    .await?;
                Ok(serde_json::json!({
                    "category": "mounts",
                    "count": unlocked.len(),
                    "unlocked": unlocked,
                }))
            }
            "dyes" | "minis" | "gliders" | "titles" | "outfits" | "novelties" => {
                let (acct_ep, def_ep) = match cat.as_str() {
                    "dyes" => ("/account/dyes", "/colors?ids=all"),
                    "minis" => ("/account/minis", "/minis?ids=all"),
                    "gliders" => ("/account/gliders", "/gliders?ids=all"),
                    "titles" => ("/account/titles", "/titles?ids=all"),
                    "outfits" => ("/account/outfits", "/outfits?ids=all"),
                    "novelties" => ("/account/novelties", "/novelties?ids=all"),
                    _ => unreachable!(),
                };
                let is_novelties = cat == "novelties";

                let (unlocked_ids, defs): (Vec<u64>, Vec<serde_json::Value>) = tokio::try_join!(
                    self.get_account_json(acct_ep, api_key, force_refresh),
                    self.get_cached_static_json(def_ep, def_ep, STATIC_DEF_TTL_SECS, false),
                )?;
                let unlocked_set: HashSet<u64> = unlocked_ids.iter().copied().collect();

                let mut matched = Vec::new();
                for def in defs {
                    let Some(id) = def["id"].as_u64() else { continue };
                    let name = def["name"].as_str().unwrap_or_default();
                    let is_unlocked = unlocked_set.contains(&id);
                    let slot = if is_novelties {
                        def["slot"].as_str().filter(|s| !s.is_empty())
                    } else {
                        None
                    };

                    let include = if let Some(ref q) = needle {
                        name.to_lowercase().contains(q)
                            || slot.is_some_and(|s| s.eq_ignore_ascii_case(q))
                    } else {
                        is_unlocked
                    };

                    if include {
                        let mut entry = serde_json::json!({
                            "id": id,
                            "name": name,
                            "unlocked": is_unlocked,
                        });
                        if let Some(slot_str) = slot {
                            entry["slot"] = serde_json::Value::String(slot_str.to_string());
                        }
                        if is_novelties
                            && let Some(unlock_items) = def["unlock_item"].as_array()
                        {
                            let unlock_item_ids: Vec<u64> = unlock_items
                                .iter()
                                .filter_map(|v| v.as_u64())
                                .collect();
                            if !unlock_item_ids.is_empty() {
                                entry["unlock_item_ids"] = serde_json::json!(unlock_item_ids);
                            }
                        }
                        matched.push(entry);
                    }
                }
                let match_limit = if is_novelties { 200 } else { 50 };
                let total_matches = matched.len();
                let truncated = total_matches > match_limit;
                matched.truncate(match_limit);

                let mut payload = serde_json::json!({
                    "category": cat,
                    "total_unlocked": unlocked_set.len(),
                    "matches": matched,
                });
                if truncated {
                    payload["truncated"] = serde_json::Value::Bool(true);
                    payload["total_matches"] = serde_json::json!(total_matches);
                }
                Ok(payload)
            }
            "skins" => {
                let unlocked_ids: Vec<u64> = self
                    .get_account_json("/account/skins", api_key, force_refresh)
                    .await?;
                let unlocked_set: HashSet<u64> = unlocked_ids.iter().copied().collect();

                let Some(raw_q) = query.map(str::trim).filter(|q| !q.is_empty()) else {
                    return Ok(serde_json::json!({
                        "category": "skins",
                        "total_unlocked": unlocked_set.len(),
                        "note": "Pass comma-separated numeric skin IDs (e.g. \"6245,6246\") or a name substring (resolved via local item_cache `default_skin` and transmutation `details.skins`) in `query` to check specific skin unlocks.",
                        "sample_count": unlocked_set.len(),
                    }));
                };

                // Mode 1: comma-separated numeric skin IDs (live /v2/skins?ids=...)
                let tokens: Vec<&str> = raw_q
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .collect();
                if tokens.is_empty() {
                    return Ok(serde_json::json!({
                        "category": "skins",
                        "total_unlocked": unlocked_set.len(),
                        "matches": [],
                        "hint": "Provide one or more numeric skin IDs (comma-separated) or a non-empty skin/item name substring.",
                    }));
                }

                let parsed_ids: Option<Vec<u64>> = tokens
                    .iter()
                    .map(|t| t.parse::<u64>().ok())
                    .collect();

                if let Some(ids) = parsed_ids {
                    let mut seen = HashSet::new();
                    let all_unique_ids: Vec<u64> =
                        ids.into_iter().filter(|id| seen.insert(*id)).collect();
                    let total_requested = all_unique_ids.len();
                    let truncated = total_requested > 200;
                    let unique_ids: Vec<u64> = all_unique_ids.into_iter().take(200).collect();

                    let skin_names = self
                        .get_named_defs_by_ids("skin_def", "/skins", &unique_ids)
                        .await
                        .unwrap_or_else(|err| {
                            tracing::warn!(error = %err, "Failed to resolve skin names for check_unlocks");
                            HashMap::new()
                        });
                    let matches: Vec<serde_json::Value> = unique_ids
                        .iter()
                        .map(|id| {
                            let mut entry = serde_json::json!({
                                "id": id,
                                "unlocked": unlocked_set.contains(id),
                            });
                            if let Some(name) = skin_names.get(id) {
                                entry["name"] = serde_json::Value::String(name.clone());
                            }
                            entry
                        })
                        .collect();
                    let mut payload = serde_json::json!({
                        "category": "skins",
                        "total_unlocked": unlocked_set.len(),
                        "matches": matches,
                    });
                    if truncated {
                        payload["truncated"] = serde_json::Value::Bool(true);
                        payload["total_requested_ids"] = serde_json::json!(total_requested);
                    }
                    return Ok(payload);
                }

                // Mode 2: name substring via local SQLite item_cache (top-level `default_skin`
                // on Armor/Weapon/Back items and `details.skins` on Transmutation consumables),
                // preserving search_items_by_name relevance order before truncating.
                let cached_items = self.cache.search_items_by_name(raw_q, 100).await?;
                let mut skin_ids: Vec<u64> = Vec::new();
                let mut skin_id_to_item_name: HashMap<u64, String> = HashMap::new();
                for item in cached_items {
                    if let Some(skin_id) = item.default_skin
                        && let std::collections::hash_map::Entry::Vacant(e) =
                            skin_id_to_item_name.entry(skin_id)
                    {
                        e.insert(item.name.clone());
                        skin_ids.push(skin_id);
                    }
                    if let Some(skins_arr) = item
                        .details
                        .as_ref()
                        .and_then(|d| d.get("skins"))
                        .and_then(|v| v.as_array())
                    {
                        for skin_id in skins_arr.iter().filter_map(|v| v.as_u64()) {
                            if let std::collections::hash_map::Entry::Vacant(e) =
                                skin_id_to_item_name.entry(skin_id)
                            {
                                e.insert(item.name.clone());
                                skin_ids.push(skin_id);
                            }
                        }
                    }
                    if skin_ids.len() >= 50 {
                        break;
                    }
                }
                skin_ids.truncate(50);

                let skin_names = if skin_ids.is_empty() {
                    HashMap::new()
                } else {
                    self.get_named_defs_by_ids("skin_def", "/skins", &skin_ids)
                        .await
                        .unwrap_or_else(|err| {
                            tracing::warn!(error = %err, "Failed to resolve skin names from item_cache");
                            HashMap::new()
                        })
                };

                let matches: Vec<serde_json::Value> = skin_ids
                    .iter()
                    .map(|id| {
                        let name = skin_names
                            .get(id)
                            .or_else(|| skin_id_to_item_name.get(id))
                            .cloned()
                            .unwrap_or_default();
                        serde_json::json!({
                            "id": id,
                            "name": name,
                            "unlocked": unlocked_set.contains(id),
                        })
                    })
                    .collect();

                let mut payload = serde_json::json!({
                    "category": "skins",
                    "total_unlocked": unlocked_set.len(),
                    "matches": matches,
                });
                if skin_ids.is_empty() {
                    payload["hint"] = serde_json::json!(
                        "No skins matched via local SQLite item_cache (`default_skin` or transmutation `details.skins`). Pass comma-separated numeric skin IDs (e.g. from lookup_item or get_achievement_category) to check live, or run `guild-wars-2-mcp --sync-items` to populate the local catalog."
                    );
                }
                Ok(payload)
            }
            _ => Err(CoreError::Other(format!(
                "Unsupported unlock category '{category}'. Supported: mounts, dyes, minis, gliders, titles, outfits, novelties, skins."
            ))),
        }
    }

    /// Browse or filter Guild Wars 2 achievement groups and categories from
    /// `/v2/achievements/groups` and `/v2/achievements/categories`.
    /// Public endpoint (no API key required).
    pub async fn list_achievement_categories(
        &self,
        group: Option<&str>,
        query: Option<&str>,
    ) -> Result<serde_json::Value> {
        let (groups, categories) = tokio::try_join!(
            self.get_all_achievement_groups(),
            self.get_all_achievement_categories(),
        )?;

        let cat_by_id: HashMap<u64, &AchievementCategory> =
            categories.iter().map(|c| (c.id, c)).collect();

        let group_filter = group
            .map(|g| g.trim().to_lowercase())
            .filter(|g| !g.is_empty());
        let query_filter = query
            .map(|q| q.trim().to_lowercase())
            .filter(|q| !q.is_empty());

        let mut sorted_groups = groups;
        sorted_groups.sort_by(|a, b| a.order.cmp(&b.order).then_with(|| a.name.cmp(&b.name)));

        let mut assigned_cat_ids: HashSet<u64> = HashSet::new();
        let mut out_groups: Vec<serde_json::Value> = Vec::new();
        let mut total_categories = 0usize;

        for grp in &sorted_groups {
            for &cid in &grp.categories {
                assigned_cat_ids.insert(cid);
            }

            if let Some(ref gf) = group_filter
                && !grp.name.to_lowercase().contains(gf)
                && !grp.id.eq_ignore_ascii_case(gf)
            {
                continue;
            }

            let group_matches_query = query_filter
                .as_ref()
                .map(|qf| {
                    grp.name.to_lowercase().contains(qf)
                        || grp.description.to_lowercase().contains(qf)
                })
                .unwrap_or(false);

            let mut grp_cats: Vec<&AchievementCategory> = grp
                .categories
                .iter()
                .filter_map(|cid| cat_by_id.get(cid).copied())
                .filter(|cat| {
                    if let Some(ref qf) = query_filter {
                        group_matches_query
                            || cat.name.to_lowercase().contains(qf)
                            || cat.description.to_lowercase().contains(qf)
                    } else {
                        true
                    }
                })
                .collect();

            grp_cats.sort_by(|a, b| a.order.cmp(&b.order).then_with(|| a.id.cmp(&b.id)));

            if query_filter.is_some() && grp_cats.is_empty() {
                continue;
            }

            total_categories += grp_cats.len();
            let cats_json: Vec<serde_json::Value> = grp_cats
                .into_iter()
                .map(|cat| {
                    let mut obj = serde_json::json!({
                        "id": cat.id,
                        "name": cat.name,
                        "achievement_count": cat.achievements.len(),
                    });
                    if !cat.description.is_empty() {
                        obj["description"] = serde_json::Value::String(cat.description.clone());
                    }
                    obj
                })
                .collect();

            let mut grp_json = serde_json::json!({
                "id": grp.id,
                "name": grp.name,
                "categories": cats_json,
            });
            if !grp.description.is_empty() {
                grp_json["description"] = serde_json::Value::String(grp.description.clone());
            }
            out_groups.push(grp_json);
        }

        // Surface any ungrouped categories that match the query when no specific group filter is set
        if group_filter.is_none() {
            let mut ungrouped: Vec<&AchievementCategory> = categories
                .iter()
                .filter(|c| !assigned_cat_ids.contains(&c.id))
                .filter(|cat| {
                    if let Some(ref qf) = query_filter {
                        cat.name.to_lowercase().contains(qf)
                            || cat.description.to_lowercase().contains(qf)
                    } else {
                        false
                    }
                })
                .collect();
            ungrouped.sort_by(|a, b| a.order.cmp(&b.order).then_with(|| a.id.cmp(&b.id)));
            if !ungrouped.is_empty() {
                total_categories += ungrouped.len();
                let cats_json: Vec<serde_json::Value> = ungrouped
                    .into_iter()
                    .map(|cat| {
                        let mut obj = serde_json::json!({
                            "id": cat.id,
                            "name": cat.name,
                            "achievement_count": cat.achievements.len(),
                        });
                        if !cat.description.is_empty() {
                            obj["description"] =
                                serde_json::Value::String(cat.description.clone());
                        }
                        obj
                    })
                    .collect();
                out_groups.push(serde_json::json!({
                    "id": "ungrouped",
                    "name": "Ungrouped",
                    "categories": cats_json,
                }));
            }
        }

        Ok(serde_json::json!({
            "group_count": out_groups.len(),
            "category_count": total_categories,
            "groups": out_groups,
        }))
    }

    /// Fetch all achievements and collections in a GW2 achievement category (by numeric category ID
    /// or category name substring), including unstarted (0-progress) achievements, tiers, AP
    /// earned/remaining, repeatable caps, prerequisites, rewards, and resolved collection bits.
    /// Works without an API key; when an API key with `progression` scope is configured, joins
    /// `/v2/account/achievements` to annotate progress and compute category AP summaries.
    pub async fn get_achievement_category(
        &self,
        api_key: Option<&str>,
        category: &str,
        only_incomplete: bool,
        only_mastery_points: bool,
        include_bits: bool,
        force_refresh: bool,
    ) -> Result<serde_json::Value> {
        let trimmed = category.trim();
        if trimmed.is_empty() {
            return Err(CoreError::Other(
                "Category ID or name cannot be empty. Call list_achievement_categories to browse available categories."
                    .into(),
            ));
        }

        // Resolve category ID (either direct numeric ID or via cached categories catalog)
        let category_id: u64 = if let Ok(id) = trimmed.parse::<u64>() {
            id
        } else {
            let all_cats = self.get_all_achievement_categories().await?;
            let needle = trimmed.to_lowercase();

            let mut exact_matches: Vec<&AchievementCategory> = all_cats
                .iter()
                .filter(|c| c.name.to_lowercase() == needle)
                .collect();
            exact_matches.sort_by(|a, b| a.order.cmp(&b.order).then_with(|| a.id.cmp(&b.id)));

            let candidates: Vec<&AchievementCategory> = if !exact_matches.is_empty() {
                exact_matches
            } else {
                let mut substr_matches: Vec<&AchievementCategory> = all_cats
                    .iter()
                    .filter(|c| c.name.to_lowercase().contains(&needle))
                    .collect();
                substr_matches.sort_by(|a, b| a.order.cmp(&b.order).then_with(|| a.id.cmp(&b.id)));
                substr_matches
            };

            match candidates.len() {
                0 => {
                    return Err(CoreError::NotFound(format!(
                        "No achievement category matching '{trimmed}'. Call list_achievement_categories to browse available categories."
                    )));
                }
                1 => candidates[0].id,
                _ => {
                    // Best-effort group lookup so callers can distinguish Historical vs current categories
                    let group_by_cat: HashMap<u64, String> = match self.get_all_achievement_groups().await {
                        Ok(groups) => {
                            let mut map = HashMap::new();
                            for g in groups {
                                for cid in g.categories {
                                    map.entry(cid).or_insert_with(|| g.name.clone());
                                }
                            }
                            map
                        }
                        Err(_) => HashMap::new(),
                    };
                    let listing: Vec<String> = candidates
                        .iter()
                        .take(15)
                        .map(|c| match group_by_cat.get(&c.id) {
                            Some(gname) => format!("{} (id: {}, group: {})", c.name, c.id, gname),
                            None => format!("{} (id: {})", c.name, c.id),
                        })
                        .collect();
                    return Err(CoreError::Other(format!(
                        "Ambiguous achievement category '{trimmed}' matched {} categories: {}. Pass the numeric category ID to disambiguate.",
                        candidates.len(),
                        listing.join(", ")
                    )));
                }
            }
        };

        let cat_path = format!("/achievements/categories/{category_id}");
        let cat_cache_key = format!("ach_category_{category_id}");
        let cat_404_key = format!("ach_category_404_{category_id}");
        let rotation_ttl = DAILY_ROTATION_TTL_SECS.min(secs_until_next_utc_midnight(Utc::now()));
        let trimmed_key = api_key.map(str::trim).filter(|s| !s.is_empty());

        let category_fut = async {
            if let Ok(Some(true)) = self.cache.get_json::<bool>("static", &cat_404_key).await {
                return Err(CoreError::NotFound(format!(
                    "Achievement category ID {category_id} not found."
                )));
            }
            let cat: AchievementCategory = match self
                .get_cached_static_json(&cat_cache_key, &cat_path, rotation_ttl, false)
                .await
            {
                Ok(c) => c,
                Err(CoreError::ApiError { status: 404, .. }) => {
                    let _ = self
                        .cache
                        .set_json("static", &cat_404_key, &true, NEGATIVE_CACHE_TTL_SECS)
                        .await;
                    return Err(CoreError::NotFound(format!(
                        "Achievement category ID {category_id} not found."
                    )));
                }
                Err(e) => return Err(e),
            };
            let defs_by_id = self.get_achievement_defs_by_ids(&cat.achievements).await?;
            Ok::<_, CoreError>((cat, defs_by_id))
        };

        let account_fut = async {
            let mut progress_map: Option<HashMap<u64, AccountAchievement>> = None;
            let mut account_progress_note: Option<String> = None;

            if let Some(key) = trimmed_key {
                match self
                    .ensure_permissions(key, &["progression"], force_refresh)
                    .await
                {
                    Ok(_) => {
                        match self
                            .get_account_json::<Vec<AccountAchievement>>(
                                "/account/achievements",
                                key,
                                force_refresh,
                            )
                            .await
                        {
                            Ok(achs) => {
                                progress_map =
                                    Some(achs.into_iter().map(|a| (a.id, a)).collect());
                            }
                            Err(err) => {
                                tracing::warn!(
                                    error = %err,
                                    "Failed to fetch /account/achievements for achievement category"
                                );
                                account_progress_note = Some(format!(
                                    "Could not load account achievement progress: {err}"
                                ));
                            }
                        }
                    }
                    Err(CoreError::MissingPermission(scope)) => {
                        account_progress_note = Some(format!(
                            "API key is missing '{scope}' permission; returning public category achievements without account progress."
                        ));
                    }
                    Err(err) => {
                        tracing::warn!(
                            error = %err,
                            "Failed to validate API key for achievement category progress"
                        );
                        account_progress_note = Some(format!(
                            "Could not validate API key for progress; returning public category achievements only ({err})."
                        ));
                    }
                }
            }

            (progress_map, account_progress_note)
        };

        let (cat_res, (progress_map, account_progress_note)) =
            tokio::join!(category_fut, account_fut);
        let (cat, defs_by_id) = cat_res?;

        // Deduplicate category achievements while preserving official category order
        let mut seen_ids = HashSet::new();
        let ordered_defs: Vec<&AchievementDef> = cat
            .achievements
            .iter()
            .filter(|id| seen_ids.insert(**id))
            .filter_map(|id| defs_by_id.get(id))
            .collect();

        let include_account_progress = progress_map.is_some();

        // Compute category-level summary across ALL achievements in the category before filtering
        let mut completed_count = 0usize;
        let mut in_progress_count = 0usize;
        let mut not_started_count = 0usize;
        let mut earned_ap = 0u32;
        let mut remaining_ap = 0u32;
        let mut has_uncapped_repeatable_ap = false;

        if let Some(ref pmap) = progress_map {
            for &def in &ordered_defs {
                let prog = pmap.get(&def.id);
                let (earned, remaining) = compute_achievement_points(def, prog);
                earned_ap = earned_ap.saturating_add(earned);
                match remaining {
                    Some(rem) => remaining_ap = remaining_ap.saturating_add(rem),
                    None => has_uncapped_repeatable_ap = true,
                }

                if is_achievement_fully_complete(def, prog) {
                    completed_count += 1;
                } else if prog.is_some_and(|p| {
                    p.done
                        || p.current.unwrap_or(0) > 0
                        || !p.bits.is_empty()
                        || p.repeated.unwrap_or(0) > 0
                }) {
                    in_progress_count += 1;
                } else {
                    not_started_count += 1;
                }
            }
        }

        // Apply optional `only_incomplete` and `only_mastery_points` filters
        let filtered_targets: Vec<(&AchievementDef, Option<&AccountAchievement>)> = ordered_defs
            .iter()
            .filter_map(|&def| {
                let prog = progress_map.as_ref().and_then(|pm| pm.get(&def.id));
                if only_incomplete
                    && include_account_progress
                    && is_achievement_fully_complete(def, prog)
                {
                    return None;
                }
                if only_mastery_points && !has_mastery_point_reward(def) {
                    return None;
                }
                Some((def, prog))
            })
            .collect();

        // Safeguard against rate-limit amplification and huge JSON payloads on giant collection categories
        let candidate_bits_count: usize = filtered_targets
            .iter()
            .filter(|&&(def, prog)| should_include_bits(def, prog, include_bits))
            .map(|&(def, _)| def.bits.len())
            .sum();
        let (effective_include_bits, bits_omitted_reason) =
            if include_bits && candidate_bits_count > MAX_CATEGORY_EXPANDED_BITS {
                (
                    false,
                    Some(format!(
                        "Category has {candidate_bits_count} expandable collection bits across {} achievements (limit: {MAX_CATEGORY_EXPANDED_BITS}). Pass only_incomplete: true (with an API key) or inspect specific achievement IDs with search_achievements.",
                        filtered_targets.len()
                    )),
                )
            } else {
                (include_bits, None)
            };

        let ctx = self
            .resolve_achievement_context(&filtered_targets, &defs_by_id, effective_include_bits)
            .await;

        let achievements_json: Vec<serde_json::Value> = filtered_targets
            .iter()
            .map(|&(def, prog)| {
                format_achievement_status(
                    def,
                    prog,
                    include_account_progress,
                    effective_include_bits,
                    progress_map.as_ref(),
                    &defs_by_id,
                    &ctx,
                )
            })
            .collect();

        let effective_only_incomplete = only_incomplete && include_account_progress;
        let mut payload = serde_json::json!({
            "category_id": cat.id,
            "name": cat.name,
            "description": cat.description,
            "total_achievements": ordered_defs.len(),
            "returned_achievements": achievements_json.len(),
            "only_incomplete": effective_only_incomplete,
            "only_mastery_points": only_mastery_points,
            "account_progress_included": include_account_progress,
            "achievements": achievements_json,
        });

        if only_incomplete && !include_account_progress {
            payload["only_incomplete_note"] = serde_json::json!(
                "only_incomplete requires account progress ('progression' scope); returning all category achievements."
            );
        }
        if let Some(reason) = bits_omitted_reason {
            payload["bits_omitted_reason"] = serde_json::Value::String(reason);
        }

        if include_account_progress {
            payload["summary"] = serde_json::json!({
                "completed_count": completed_count,
                "in_progress_count": in_progress_count,
                "not_started_count": not_started_count,
                "earned_ap": earned_ap,
                "remaining_ap": remaining_ap,
                "has_uncapped_repeatable_ap": has_uncapped_repeatable_ap,
            });
        }
        if !cat.tomorrow.is_empty() {
            payload["tomorrow_achievement_ids"] = serde_json::json!(cat.tomorrow);
        }
        if let Some(note) = account_progress_note {
            payload["account_progress_note"] = serde_json::Value::String(note);
        }

        Ok(payload)
    }

    /// Check account achievement progress for one or more achievement IDs or name filters
    /// (against in-progress/completed achievements). Fetches `/account/achievements` once and
    /// returns grouped matches per query with full metadata (tiers, AP, repeats, prerequisites,
    /// rewards, and optionally resolved collection bits).
    pub async fn search_achievements<S: AsRef<str>>(
        &self,
        api_key: &str,
        queries: &[S],
        include_bits: bool,
        force_refresh: bool,
    ) -> Result<Vec<AchievementQueryResult>> {
        if queries.is_empty() {
            return Ok(Vec::new());
        }
        if queries.len() > MAX_ACHIEVEMENT_QUERIES {
            return Err(CoreError::Other(format!(
                "Too many achievement queries ({}); maximum is {MAX_ACHIEVEMENT_QUERIES} per call.",
                queries.len()
            )));
        }

        self.ensure_permissions(api_key, &["progression"], force_refresh)
            .await?;
        let acct_achs: Vec<AccountAchievement> = self
            .get_account_json("/account/achievements", api_key, force_refresh)
            .await?;
        let progress_map: HashMap<u64, AccountAchievement> =
            acct_achs.into_iter().map(|a| (a.id, a)).collect();

        let mut numeric_ids: Vec<u64> = Vec::new();
        let mut numeric_seen: HashSet<u64> = HashSet::new();
        let mut has_text_queries = false;

        for q in queries {
            let trimmed = q.as_ref().trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Ok(id) = trimmed.parse::<u64>() {
                if numeric_seen.insert(id) {
                    numeric_ids.push(id);
                }
            } else {
                has_text_queries = true;
            }
        }

        // Resolve explicitly requested numeric achievement IDs (cache + batched /achievements?ids=...)
        let defs_by_id: HashMap<u64, AchievementDef> = if !numeric_ids.is_empty() {
            self.get_achievement_defs_by_ids(&numeric_ids).await?
        } else {
            HashMap::new()
        };

        // Load tracked account achievement definitions once if any text query is present
        let mut tracked_defs: Vec<AchievementDef> = Vec::new();
        if has_text_queries {
            let mut all_ids: Vec<u64> = progress_map.keys().copied().collect();
            all_ids.sort_unstable();

            let uncached_keys: Vec<String> = all_ids
                .iter()
                .filter(|id| !defs_by_id.contains_key(id))
                .map(u64::to_string)
                .collect();
            let cached_tracked = self
                .cache
                .get_json_many::<AchievementDef>(ACHIEVEMENT_DEF_CACHE_NS, &uncached_keys)
                .await
                .unwrap_or_default();

            let mut missing_ids = Vec::new();
            for id in &all_ids {
                if let Some(d) = defs_by_id.get(id) {
                    tracked_defs.push(d.clone());
                } else if let Some(d) = cached_tracked.get(&id.to_string()) {
                    tracked_defs.push(d.clone());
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
                    let cache_entries: Vec<(String, &AchievementDef)> = fetched
                        .iter()
                        .map(|d| (d.id.to_string(), d))
                        .collect();
                    let _ = self
                        .cache
                        .set_json_many(
                            ACHIEVEMENT_DEF_CACHE_NS,
                            &cache_entries,
                            STATIC_DEF_TTL_SECS * 7,
                        )
                        .await;
                    tracked_defs.extend(fetched);
                }
            }

            tracked_defs.sort_by_key(|d| d.id);
        }

        // Collect all matched achievements across queries to resolve bits/rewards/prereqs in one batch
        let mut known_defs: HashMap<u64, AchievementDef> = defs_by_id.clone();
        for def in &tracked_defs {
            known_defs.entry(def.id).or_insert_with(|| def.clone());
        }

        let matched_defs: Vec<&AchievementDef> =
            collect_matched_achievement_defs(&defs_by_id, &tracked_defs, queries);
        let targets: Vec<(&AchievementDef, Option<&AccountAchievement>)> = matched_defs
            .into_iter()
            .map(|def| (def, progress_map.get(&def.id)))
            .collect();
        let ctx = self
            .resolve_achievement_context(&targets, &known_defs, include_bits)
            .await;

        Ok(match_achievements_batch(
            &progress_map,
            &defs_by_id,
            &tracked_defs,
            queries,
            include_bits,
            &known_defs,
            &ctx,
        ))
    }

    /// Get today's active Daily and Daily Recommended Fractals from `/v2/achievements/categories/88`.
    /// When an API key with `progression` permission is available, annotates each entry with account
    /// completion status (and `account_fractal_level` when `account` scope is present).
    pub async fn get_daily_fractals(
        &self,
        api_key: Option<&str>,
        force_refresh: bool,
    ) -> Result<serde_json::Value> {
        let cat_path = format!("/achievements/categories/{DAILY_FRACTALS_CATEGORY_ID}");
        // Clamp shared public rotation cache TTL to 00:00 UTC reset so daily rollover is immediate
        // and unauthenticated callers cannot force-bypass the shared public cache.
        let rotation_ttl = DAILY_ROTATION_TTL_SECS.min(secs_until_next_utc_midnight(Utc::now()));
        let trimmed_key = api_key.map(str::trim).filter(|s| !s.is_empty());

        let rotation_fut = async {
            let category: AchievementCategory = self
                .get_cached_static_json("daily_fractals_cat88", &cat_path, rotation_ttl, false)
                .await?;
            let defs_by_id = self
                .get_achievement_defs_by_ids(&category.achievements)
                .await?;
            Ok::<_, CoreError>((category, defs_by_id))
        };

        let account_fut = async {
            let mut completed_ids: Option<HashSet<u64>> = None;
            let mut account_fractal_level: Option<u32> = None;
            let mut account_progress_note: Option<String> = None;

            if let Some(key) = trimmed_key {
                match self
                    .ensure_permissions(key, &["progression"], force_refresh)
                    .await
                {
                    Ok(token) => {
                        let has_account_scope = token.permissions.iter().any(|p| p == "account");
                        let (achs_res, acct_res) = tokio::join!(
                            self.get_account_json::<Vec<AccountAchievement>>(
                                "/account/achievements",
                                key,
                                force_refresh,
                            ),
                            async {
                                if has_account_scope {
                                    Some(
                                        self.get_account_json::<AccountInfo>(
                                            "/account",
                                            key,
                                            force_refresh,
                                        )
                                        .await,
                                    )
                                } else {
                                    None
                                }
                            }
                        );

                        match achs_res {
                            Ok(achs) => {
                                completed_ids = Some(
                                    achs.into_iter()
                                        .filter(|a| a.done)
                                        .map(|a| a.id)
                                        .collect(),
                                );
                            }
                            Err(err) => {
                                tracing::warn!(
                                    error = %err,
                                    "Failed to fetch /account/achievements for daily fractals"
                                );
                                account_progress_note = Some(format!(
                                    "Could not load account completion status: {err}"
                                ));
                            }
                        }

                        match acct_res {
                            Some(Ok(acct)) => {
                                account_fractal_level = Some(acct.fractal_level);
                            }
                            Some(Err(err)) => {
                                tracing::warn!(
                                    error = %err,
                                    "Failed to fetch /account for daily fractals level"
                                );
                            }
                            None => {}
                        }
                    }
                    Err(CoreError::MissingPermission(scope)) => {
                        account_progress_note = Some(format!(
                            "API key is missing '{scope}' permission; returning public Daily Fractal rotation without account completion status."
                        ));
                    }
                    Err(err) => {
                        tracing::warn!(
                            error = %err,
                            "Failed to validate API key for daily fractals account progress"
                        );
                        account_progress_note = Some(format!(
                            "Could not validate API key for completion status; returning public rotation only ({err})."
                        ));
                    }
                }
            }

            (completed_ids, account_fractal_level, account_progress_note)
        };

        let (rotation_res, (completed_ids, account_fractal_level, account_progress_note)) =
            tokio::join!(rotation_fut, account_fut);
        let (category, defs_by_id) = rotation_res?;

        let mut daily_by_fractal: BTreeMap<String, Vec<(u32, serde_json::Value)>> = BTreeMap::new();
        let mut recommended: Vec<(u32, serde_json::Value)> = Vec::new();
        let mut other: Vec<serde_json::Value> = Vec::new();
        let mut seen_ids: HashSet<u64> = HashSet::new();

        for &id in &category.achievements {
            if !seen_ids.insert(id) {
                continue;
            }
            let Some(def) = defs_by_id.get(&id) else {
                continue;
            };
            let completed = completed_ids.as_ref().map(|set| set.contains(&id));

            if let Some((tier, fractal_name)) = parse_daily_fractal_tier(&def.name) {
                let mut tier_entry = serde_json::json!({
                    "tier": tier,
                    "achievement_id": def.id,
                    "name": def.name,
                    "requirement": def.requirement,
                });
                if let Some(done) = completed {
                    tier_entry["completed"] = serde_json::Value::Bool(done);
                }
                daily_by_fractal
                    .entry(fractal_name)
                    .or_default()
                    .push((tier, tier_entry));
            } else if let Some(scale) = parse_recommended_fractal_scale(&def.name) {
                let mut rec_entry = serde_json::json!({
                    "scale": scale,
                    "achievement_id": def.id,
                    "name": def.name,
                    "requirement": def.requirement,
                });
                if let Some(done) = completed {
                    rec_entry["completed"] = serde_json::Value::Bool(done);
                }
                recommended.push((scale, rec_entry));
            } else {
                let mut other_entry = serde_json::json!({
                    "achievement_id": def.id,
                    "name": def.name,
                    "requirement": def.requirement,
                });
                if let Some(done) = completed {
                    other_entry["completed"] = serde_json::Value::Bool(done);
                }
                other.push(other_entry);
            }
        }

        let daily_fractals: Vec<serde_json::Value> = daily_by_fractal
            .into_iter()
            .map(|(fractal, mut tiers)| {
                tiers.sort_by_key(|(tier, _)| *tier);
                let tiers_json: Vec<serde_json::Value> =
                    tiers.into_iter().map(|(_, v)| v).collect();
                serde_json::json!({
                    "fractal": fractal,
                    "tiers": tiers_json,
                })
            })
            .collect();

        recommended.sort_by_key(|(scale, _)| *scale);
        let recommended_fractals: Vec<serde_json::Value> =
            recommended.into_iter().map(|(_, v)| v).collect();

        let mut payload = serde_json::json!({
            "category_id": category.id,
            "category_name": category.name,
            "account_progress_included": completed_ids.is_some(),
            "account_fractal_level": account_fractal_level,
            "daily_fractals": daily_fractals,
            "recommended_fractals": recommended_fractals,
        });
        if !other.is_empty() {
            payload["other_achievements"] = serde_json::Value::Array(other);
        }
        if let Some(note) = account_progress_note {
            payload["account_progress_note"] = serde_json::Value::String(note);
        }

        Ok(payload)
    }

    /// Get the account's daily and weekly reset completion progress across World Bosses,
    /// Hero's Choice Map Chests, Daily Time-Gated Crafting, Dungeon Paths, and Weekly Raid Encounters.
    pub async fn get_daily_weekly_progress<S: AsRef<str>>(
        &self,
        api_key: &str,
        categories: &[S],
        force_refresh: bool,
    ) -> Result<serde_json::Value> {
        let selection = DailyWeeklyCategorySelection::parse(categories)?;
        self.ensure_permissions(api_key, &["progression"], force_refresh)
            .await?;

        let (wb_res, mc_res, dc_res, dg_res, raid_res) = tokio::join!(
            async {
                if selection.world_bosses {
                    Some(
                        self.fetch_id_checklist(
                            "worldbosses_all",
                            "/worldbosses",
                            "/account/worldbosses",
                            api_key,
                            force_refresh,
                        )
                        .await,
                    )
                } else {
                    None
                }
            },
            async {
                if selection.map_chests {
                    Some(
                        self.fetch_id_checklist(
                            "mapchests_all",
                            "/mapchests",
                            "/account/mapchests",
                            api_key,
                            force_refresh,
                        )
                        .await,
                    )
                } else {
                    None
                }
            },
            async {
                if selection.daily_crafting {
                    Some(
                        self.fetch_id_checklist(
                            "dailycrafting_all",
                            "/dailycrafting",
                            "/account/dailycrafting",
                            api_key,
                            force_refresh,
                        )
                        .await,
                    )
                } else {
                    None
                }
            },
            async {
                if selection.dungeons {
                    Some(
                        tokio::try_join!(
                            self.get_cached_static_json::<Vec<DungeonDef>>(
                                "dungeons_all",
                                "/dungeons?ids=all",
                                STATIC_DEF_TTL_SECS,
                                false,
                            ),
                            self.get_account_json::<Vec<String>>(
                                "/account/dungeons",
                                api_key,
                                force_refresh,
                            ),
                        ),
                    )
                } else {
                    None
                }
            },
            async {
                if selection.raids {
                    Some(
                        tokio::try_join!(
                            self.get_cached_static_json::<Vec<RaidDef>>(
                                "raids_all",
                                "/raids?ids=all",
                                STATIC_DEF_TTL_SECS,
                                false,
                            ),
                            self.get_account_json::<Vec<String>>(
                                "/account/raids",
                                api_key,
                                force_refresh,
                            ),
                        ),
                    )
                } else {
                    None
                }
            }
        );

        let mut payload = serde_json::Map::new();
        let mut errors = serde_json::Map::new();
        let mut succeeded_count = 0usize;
        let mut first_err: Option<CoreError> = None;

        for (key, res) in [
            ("world_bosses", wb_res),
            ("map_chests", mc_res),
            ("daily_crafting", dc_res),
        ] {
            if let Some(res) = res {
                match res {
                    Ok((all_ids, done_ids)) => {
                        succeeded_count += 1;
                        payload.insert(
                            key.into(),
                            summarize_id_checklist("daily", &all_ids, &done_ids),
                        );
                    }
                    Err(err) => {
                        tracing::warn!(category = key, error = %err, "Failed to fetch daily progress category");
                        errors.insert(key.into(), serde_json::Value::String(err.to_string()));
                        if first_err.is_none() {
                            first_err = Some(err);
                        }
                        payload.insert(key.into(), serde_json::Value::Null);
                    }
                }
            }
        }

        if let Some(res) = dg_res {
            match res {
                Ok((dungeons, done_paths)) => {
                    succeeded_count += 1;
                    payload.insert(
                        "dungeons".into(),
                        summarize_dungeon_progress(&dungeons, &done_paths),
                    );
                }
                Err(err) => {
                    tracing::warn!(error = %err, "Failed to fetch dungeon progress");
                    errors.insert("dungeons".into(), serde_json::Value::String(err.to_string()));
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                    payload.insert("dungeons".into(), serde_json::Value::Null);
                }
            }
        }

        if let Some(res) = raid_res {
            match res {
                Ok((raids, done_encounters)) => {
                    succeeded_count += 1;
                    payload.insert(
                        "raids".into(),
                        summarize_raid_progress(&raids, &done_encounters),
                    );
                }
                Err(err) => {
                    tracing::warn!(error = %err, "Failed to fetch raid progress");
                    errors.insert("raids".into(), serde_json::Value::String(err.to_string()));
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                    payload.insert("raids".into(), serde_json::Value::Null);
                }
            }
        }

        if succeeded_count == 0
            && let Some(err) = first_err
        {
            return Err(err);
        }

        if !errors.is_empty() {
            payload.insert("errors".into(), serde_json::Value::Object(errors));
        }

        Ok(serde_json::Value::Object(payload))
    }

    /// Get the account's unlocked mastery tracks, tier progress, and mastery point balances per region.
    pub async fn get_masteries(
        &self,
        api_key: &str,
        region: Option<&str>,
        query: Option<&str>,
        force_refresh: bool,
    ) -> Result<serde_json::Value> {
        self.ensure_permissions(api_key, &["progression"], force_refresh)
            .await?;

        let (defs_res, acct_masteries_res, acct_points_res) = tokio::join!(
            self.get_cached_static_json::<Vec<MasteryDef>>(
                "masteries_all",
                "/masteries?ids=all",
                STATIC_DEF_TTL_SECS,
                false,
            ),
            self.get_account_json::<Vec<AccountMastery>>(
                "/account/masteries",
                api_key,
                force_refresh,
            ),
            self.get_account_json::<AccountMasteryPoints>(
                "/account/mastery/points",
                api_key,
                force_refresh,
            ),
        );

        let mut defs = defs_res?;
        let acct_masteries = acct_masteries_res?;
        let mut mastery_points_note: Option<String> = None;
        let acct_points = match acct_points_res {
            Ok(pts) => Some(pts),
            Err(err) => {
                tracing::warn!(error = %err, "Failed to fetch /account/mastery/points");
                mastery_points_note = Some(format!(
                    "Could not load mastery point balances: {err}"
                ));
                None
            }
        };

        let unlocked_map: HashMap<u64, usize> = acct_masteries
            .into_iter()
            .map(|m| (m.id, m.level))
            .collect();

        let region_filter = region
            .map(|r| r.trim().to_lowercase())
            .filter(|r| !r.is_empty());
        let query_filter = query
            .map(|q| q.trim().to_lowercase())
            .filter(|q| !q.is_empty());

        defs.sort_by(|a, b| {
            a.region
                .cmp(&b.region)
                .then_with(|| a.order.cmp(&b.order))
                .then_with(|| a.id.cmp(&b.id))
        });

        let mut tracks = Vec::new();
        let mut completed_tracks = 0usize;
        let mut in_progress_tracks = 0usize;
        let mut locked_tracks = 0usize;
        let mut total_levels_unlocked = 0usize;
        let mut total_levels_possible = 0usize;

        for def in defs {
            if let Some(ref rf) = region_filter
                && !mastery_region_matches(&def.region, rf)
            {
                continue;
            }
            if let Some(ref qf) = query_filter {
                let name_matches = def.name.to_lowercase().contains(qf);
                let tier_matches = def
                    .levels
                    .iter()
                    .any(|lvl| lvl.name.to_lowercase().contains(qf));
                if !name_matches && !tier_matches {
                    continue;
                }
            }

            let max_levels = def.levels.len();
            // GW2 API `/v2/account/masteries` uses 0-indexed `level`:
            // absent => 0 unlocked tiers; `level: 0` => 1 unlocked tier (index 0).
            let unlocked_levels = unlocked_map
                .get(&def.id)
                .map(|&idx| idx.saturating_add(1).min(max_levels))
                .unwrap_or(0);
            let completed = max_levels > 0 && unlocked_levels >= max_levels;

            total_levels_unlocked += unlocked_levels;
            total_levels_possible += max_levels;
            if completed {
                completed_tracks += 1;
            } else if unlocked_levels > 0 {
                in_progress_tracks += 1;
            } else {
                locked_tracks += 1;
            }

            let unlocked_tiers: Vec<&str> = def
                .levels
                .iter()
                .take(unlocked_levels)
                .map(|l| l.name.as_str())
                .collect();
            let locked_tiers: Vec<&str> = def
                .levels
                .iter()
                .skip(unlocked_levels)
                .map(|l| l.name.as_str())
                .collect();

            let highest_unlocked_tier = unlocked_tiers.last().copied();
            let next_locked = def.levels.get(unlocked_levels);
            let next_locked_tier = next_locked.map(|l| l.name.as_str());
            let next_locked_tier_point_cost = next_locked.map(|l| l.point_cost);

            tracks.push(serde_json::json!({
                "id": def.id,
                "name": def.name,
                "region": def.region,
                "unlocked_levels": unlocked_levels,
                "max_levels": max_levels,
                "completed": completed,
                "highest_unlocked_tier": highest_unlocked_tier,
                "next_locked_tier": next_locked_tier,
                "next_locked_tier_point_cost": next_locked_tier_point_cost,
                "unlocked_tiers": unlocked_tiers,
                "locked_tiers": locked_tiers,
            }));
        }

        let mastery_points: Option<Vec<serde_json::Value>> = acct_points.map(|pts| {
            pts.totals
                .into_iter()
                .filter(|t| {
                    region_filter
                        .as_deref()
                        .map(|rf| mastery_region_matches(&t.region, rf))
                        .unwrap_or(true)
                })
                .map(|t| {
                    serde_json::json!({
                        "region": t.region,
                        "spent": t.spent,
                        "earned": t.earned,
                        "available": t.earned.saturating_sub(t.spent),
                    })
                })
                .collect()
        });

        let mut payload = serde_json::json!({
            "summary": {
                "total_tracks_matched": tracks.len(),
                "completed_tracks": completed_tracks,
                "in_progress_tracks": in_progress_tracks,
                "locked_tracks": locked_tracks,
                "total_levels_unlocked": total_levels_unlocked,
                "total_levels_possible": total_levels_possible,
            },
            "mastery_points": mastery_points,
            "tracks": tracks,
        });
        if let Some(note) = mastery_points_note {
            payload["mastery_points_note"] = serde_json::Value::String(note);
        }

        Ok(payload)
    }

    /// List all achievements across every category that award a Mastery Point in a given region
    /// (e.g. "Desert" / "Path of Fire", "Maguuma" / "Heart of Thorns", "Tyria", "Jade", etc.).
    /// Works without an API key; when an API key with `progression` scope is configured, joins
    /// `/v2/account/achievements` and `/v2/account/mastery/points` to annotate earned status,
    /// prerequisites, progress percentages, and region Mastery Point balances.
    #[allow(clippy::too_many_arguments)]
    pub async fn get_mastery_point_sources(
        &self,
        api_key: Option<&str>,
        region: &str,
        only_incomplete: bool,
        source_type: Option<&str>,
        query: Option<&str>,
        include_bits: bool,
        force_refresh: bool,
    ) -> Result<serde_json::Value> {
        let trimmed_region = region.trim();
        if trimmed_region.is_empty() {
            return Err(CoreError::Other(
                "Mastery region cannot be empty. Examples: Tyria, Maguuma (Heart of Thorns), Desert (Path of Fire), Tundra (Icebrood Saga), Jade (End of Dragons), Sky (Secrets of the Obscure), Wild (Janthir Wilds), Magic (Visions of Eternity)."
                    .into(),
            ));
        }
        let region_filter = trimmed_region.to_lowercase();
        let source_filter = MasterySourceTypeFilter::parse(source_type)?;
        let query_filter = query
            .map(|q| q.trim().to_lowercase())
            .filter(|q| !q.is_empty());
        let trimmed_key = api_key.map(str::trim).filter(|s| !s.is_empty());

        let index_fut = self.get_mastery_point_sources_index();
        let account_fut = async {
            let mut progress_map: Option<HashMap<u64, AccountAchievement>> = None;
            let mut acct_points: Option<AccountMasteryPoints> = None;
            let mut account_progress_note: Option<String> = None;
            let mut mastery_points_note: Option<String> = None;

            if let Some(key) = trimmed_key {
                match self
                    .ensure_permissions(key, &["progression"], force_refresh)
                    .await
                {
                    Ok(_) => {
                        let (achs_res, pts_res) = tokio::join!(
                            self.get_account_json::<Vec<AccountAchievement>>(
                                "/account/achievements",
                                key,
                                force_refresh,
                            ),
                            self.get_account_json::<AccountMasteryPoints>(
                                "/account/mastery/points",
                                key,
                                force_refresh,
                            ),
                        );
                        match achs_res {
                            Ok(achs) => {
                                progress_map =
                                    Some(achs.into_iter().map(|a| (a.id, a)).collect());
                            }
                            Err(err) => {
                                tracing::warn!(
                                    error = %err,
                                    "Failed to fetch /account/achievements for mastery point sources"
                                );
                                account_progress_note = Some(format!(
                                    "Could not load account achievement progress: {err}"
                                ));
                            }
                        }
                        match pts_res {
                            Ok(pts) => acct_points = Some(pts),
                            Err(err) => {
                                tracing::warn!(
                                    error = %err,
                                    "Failed to fetch /account/mastery/points for mastery point sources"
                                );
                                mastery_points_note = Some(format!(
                                    "Could not load mastery point balances: {err}"
                                ));
                            }
                        }
                    }
                    Err(CoreError::MissingPermission(scope)) => {
                        account_progress_note = Some(format!(
                            "API key is missing '{scope}' permission; returning public Mastery Point sources without account progress."
                        ));
                    }
                    Err(err) => {
                        tracing::warn!(
                            error = %err,
                            "Failed to validate API key for mastery point sources"
                        );
                        account_progress_note = Some(format!(
                            "Could not validate API key for progress; returning public Mastery Point sources only ({err})."
                        ));
                    }
                }
            }

            (
                progress_map,
                acct_points,
                account_progress_note,
                mastery_points_note,
            )
        };

        let (index_res, (progress_map, acct_points, account_progress_note, mastery_points_note)) =
            tokio::join!(index_fut, account_fut);
        let index = index_res?;

        let matched_entries: Vec<&MasteryPointIndexEntry> = index
            .entries
            .iter()
            .filter(|entry| {
                entry
                    .rewards
                    .iter()
                    .any(|r| mastery_region_matches(&r.region, &region_filter))
            })
            .collect();

        if matched_entries.is_empty() {
            let regions_hint = if index.available_regions.is_empty() {
                String::new()
            } else {
                format!(
                    " Available regions: {}.",
                    index.available_regions.join(", ")
                )
            };
            return Err(CoreError::NotFound(format!(
                "No Mastery Point sources matched region '{trimmed_region}'.{regions_hint}"
            )));
        }

        let matched_regions: Vec<String> = matched_entries
            .iter()
            .flat_map(|e| e.rewards.iter())
            .filter(|r| mastery_region_matches(&r.region, &region_filter))
            .map(|r| r.region.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();

        let matched_ids: Vec<u64> = matched_entries.iter().map(|e| e.achievement_id).collect();
        let defs_by_id = self.get_achievement_defs_by_ids(&matched_ids).await?;

        let include_account_progress = progress_map.is_some();
        let unlocked_mp_set: Option<HashSet<u64>> = acct_points
            .as_ref()
            .map(|pts| pts.unlocked.iter().copied().collect());

        struct EvaluatedSource<'a> {
            entry: &'a MasteryPointIndexEntry,
            def: &'a AchievementDef,
            prog: Option<&'a AccountAchievement>,
            mastery_point_ids: Vec<u64>,
            mastery_point_count: usize,
            is_insight: bool,
            earned: bool,
            is_in_progress: bool,
            prerequisites_met: bool,
            progress_bps: u32,
            remaining_steps: u64,
        }

        struct CategoryStats {
            group_order: u32,
            category_order: u32,
            category_id: Option<u64>,
            group_name: Option<String>,
            category_name: String,
            total_sources: usize,
            insights_count: usize,
            completed_count: usize,
            remaining_count: usize,
            remaining_insights_count: usize,
            in_progress_count: usize,
        }

        let mut total_sources = 0usize;
        let mut total_insights = 0usize;
        let mut completed_count = 0usize;
        let mut remaining_count = 0usize;
        let mut remaining_insights_count = 0usize;
        let mut in_progress_count = 0usize;
        let mut not_started_count = 0usize;
        let mut cat_stats: BTreeMap<(u32, u32, Option<u64>, String), CategoryStats> =
            BTreeMap::new();
        let mut evaluated: Vec<EvaluatedSource<'_>> = Vec::with_capacity(matched_entries.len());

        for entry in matched_entries {
            let Some(def) = defs_by_id.get(&entry.achievement_id) else {
                continue;
            };
            let region_rewards: Vec<&MasteryPointIndexReward> = entry
                .rewards
                .iter()
                .filter(|r| mastery_region_matches(&r.region, &region_filter))
                .collect();
            let mastery_point_ids: Vec<u64> =
                region_rewards.iter().filter_map(|r| r.id).collect();
            let mastery_point_count = region_rewards.len().max(1);
            let is_insight = is_mastery_insight(def);
            let prog = progress_map.as_ref().and_then(|pm| pm.get(&def.id));

            let earned = if include_account_progress {
                prog.is_some_and(|p| p.done)
                    || (!mastery_point_ids.is_empty()
                        && unlocked_mp_set
                            .as_ref()
                            .is_some_and(|u| mastery_point_ids.iter().all(|id| u.contains(id))))
            } else {
                false
            };

            let prerequisites_met = if include_account_progress {
                def.prerequisites.iter().all(|pid| {
                    progress_map
                        .as_ref()
                        .and_then(|pm| pm.get(pid))
                        .is_some_and(|p| p.done)
                })
            } else {
                true
            };

            let progress_bps = if include_account_progress {
                compute_achievement_progress_bps(def, prog, earned)
            } else {
                0
            };
            let remaining_steps = if include_account_progress {
                remaining_achievement_steps(def, prog, earned)
            } else {
                u64::MAX
            };
            let is_in_progress = include_account_progress
                && !earned
                && prog.is_some_and(|p| {
                    p.current.unwrap_or(0) > 0 || !p.bits.is_empty() || p.repeated.unwrap_or(0) > 0
                });

            total_sources += 1;
            if is_insight {
                total_insights += 1;
            }
            if include_account_progress {
                if earned {
                    completed_count += 1;
                } else {
                    remaining_count += 1;
                    if is_insight {
                        remaining_insights_count += 1;
                    }
                    if is_in_progress {
                        in_progress_count += 1;
                    } else {
                        not_started_count += 1;
                    }
                }
            }

            let cat_name = entry
                .category_name
                .clone()
                .unwrap_or_else(|| "Uncategorized".to_string());
            let cat_key = (
                entry.group_order,
                entry.category_order,
                entry.category_id,
                cat_name.clone(),
            );
            let stat = cat_stats.entry(cat_key).or_insert_with(|| CategoryStats {
                group_order: entry.group_order,
                category_order: entry.category_order,
                category_id: entry.category_id,
                group_name: entry.group_name.clone(),
                category_name: cat_name,
                total_sources: 0,
                insights_count: 0,
                completed_count: 0,
                remaining_count: 0,
                remaining_insights_count: 0,
                in_progress_count: 0,
            });
            stat.total_sources += 1;
            if is_insight {
                stat.insights_count += 1;
            }
            if include_account_progress {
                if earned {
                    stat.completed_count += 1;
                } else {
                    stat.remaining_count += 1;
                    if is_insight {
                        stat.remaining_insights_count += 1;
                    }
                    if is_in_progress {
                        stat.in_progress_count += 1;
                    }
                }
            }

            evaluated.push(EvaluatedSource {
                entry,
                def,
                prog,
                mastery_point_ids,
                mastery_point_count,
                is_insight,
                earned,
                is_in_progress,
                prerequisites_met,
                progress_bps,
                remaining_steps,
            });
        }

        // Apply filters (`only_incomplete`, `source_type`, `query`)
        let mut filtered: Vec<EvaluatedSource<'_>> = evaluated
            .into_iter()
            .filter(|src| {
                if only_incomplete && include_account_progress && src.earned {
                    return false;
                }
                match source_filter {
                    MasterySourceTypeFilter::All => {}
                    MasterySourceTypeFilter::Insights => {
                        if !src.is_insight {
                            return false;
                        }
                    }
                    MasterySourceTypeFilter::Achievements => {
                        if src.is_insight {
                            return false;
                        }
                    }
                }
                if let Some(ref qf) = query_filter {
                    let matches = src.def.name.to_lowercase().contains(qf)
                        || src.def.description.to_lowercase().contains(qf)
                        || src.def.requirement.to_lowercase().contains(qf)
                        || src
                            .entry
                            .category_name
                            .as_deref()
                            .is_some_and(|c| c.to_lowercase().contains(qf))
                        || src
                            .entry
                            .group_name
                            .as_deref()
                            .is_some_and(|g| g.to_lowercase().contains(qf));
                    if !matches {
                        return false;
                    }
                }
                true
            })
            .collect();

        // Sort so the easiest/most actionable next Mastery Points surface first:
        // 1. Incomplete before earned (when only_incomplete is false)
        // 2. Prerequisites met before locked behind prerequisites
        // 3. Bucket 0: open-world Insights, Bucket 1: in-progress (highest % then fewest steps),
        //    Bucket 2: unstarted non-insight achievements
        // 4. Deterministic Hero Panel category/achievement order
        filtered.sort_by(|a, b| {
            let bucket = |s: &EvaluatedSource<'_>| -> u8 {
                if s.is_insight {
                    0
                } else if include_account_progress && !s.earned && s.is_in_progress {
                    1
                } else {
                    2
                }
            };
            let a_bucket = bucket(a);
            let b_bucket = bucket(b);

            a.earned
                .cmp(&b.earned)
                .then_with(|| b.prerequisites_met.cmp(&a.prerequisites_met))
                .then_with(|| a_bucket.cmp(&b_bucket))
                .then_with(|| {
                    if a_bucket == 1 {
                        b.progress_bps
                            .cmp(&a.progress_bps)
                            .then_with(|| a.remaining_steps.cmp(&b.remaining_steps))
                    } else {
                        std::cmp::Ordering::Equal
                    }
                })
                .then_with(|| a.entry.group_order.cmp(&b.entry.group_order))
                .then_with(|| a.entry.category_order.cmp(&b.entry.category_order))
                .then_with(|| a.entry.category_id.cmp(&b.entry.category_id))
                .then_with(|| a.entry.achievement_order.cmp(&b.entry.achievement_order))
                .then_with(|| a.def.id.cmp(&b.def.id))
        });

        let targets: Vec<(&AchievementDef, Option<&AccountAchievement>)> =
            filtered.iter().map(|s| (s.def, s.prog)).collect();

        // Safeguard against rate-limit amplification and huge JSON payloads when include_bits is true
        let candidate_bits_count: usize = targets
            .iter()
            .filter(|&&(def, prog)| should_include_bits(def, prog, include_bits))
            .map(|&(def, _)| def.bits.len())
            .sum();
        let (effective_include_bits, bits_omitted_reason) =
            if include_bits && candidate_bits_count > MAX_CATEGORY_EXPANDED_BITS {
                (
                    false,
                    Some(format!(
                        "Matched Mastery Point sources have {candidate_bits_count} expandable collection bits across {} achievements (limit: {MAX_CATEGORY_EXPANDED_BITS}). Narrow with query or inspect specific achievement IDs with search_achievements.",
                        targets.len()
                    )),
                )
            } else {
                (include_bits, None)
            };

        let ctx = self
            .resolve_achievement_context(&targets, &defs_by_id, effective_include_bits)
            .await;

        let sources_json: Vec<serde_json::Value> = filtered
            .iter()
            .map(|src| {
                let mut obj = format_achievement_status(
                    src.def,
                    src.prog,
                    include_account_progress,
                    effective_include_bits,
                    progress_map.as_ref(),
                    &defs_by_id,
                    &ctx,
                );
                if let Some(ref group) = src.entry.group_name {
                    obj["group"] = serde_json::Value::String(group.clone());
                }
                if let Some(cid) = src.entry.category_id {
                    obj["category_id"] = serde_json::json!(cid);
                }
                if let Some(ref cname) = src.entry.category_name {
                    obj["category"] = serde_json::Value::String(cname.clone());
                }
                obj["is_insight"] = serde_json::Value::Bool(src.is_insight);
                obj["mastery_point_ids"] = serde_json::json!(src.mastery_point_ids);
                obj["mastery_point_count"] = serde_json::json!(src.mastery_point_count);
                if include_account_progress {
                    obj["mastery_point_earned"] = serde_json::Value::Bool(src.earned);
                    obj["prerequisites_met"] = serde_json::Value::Bool(src.prerequisites_met);
                    obj["progress_pct"] = serde_json::json!(f64::from(src.progress_bps) / 10.0);
                }
                obj
            })
            .collect();

        let categories_breakdown: Vec<serde_json::Value> = cat_stats
            .into_values()
            .filter(|st| {
                if only_incomplete && include_account_progress {
                    st.remaining_count > 0
                } else {
                    true
                }
            })
            .map(|st| {
                let _ = (st.group_order, st.category_order);
                let mut entry = serde_json::json!({
                    "category": st.category_name,
                    "total_sources": st.total_sources,
                    "insights_count": st.insights_count,
                });
                if let Some(cid) = st.category_id {
                    entry["category_id"] = serde_json::json!(cid);
                }
                if let Some(ref grp) = st.group_name {
                    entry["group"] = serde_json::Value::String(grp.clone());
                }
                if include_account_progress {
                    entry["completed_count"] = serde_json::json!(st.completed_count);
                    entry["remaining_count"] = serde_json::json!(st.remaining_count);
                    entry["remaining_insights_count"] =
                        serde_json::json!(st.remaining_insights_count);
                    entry["in_progress_count"] = serde_json::json!(st.in_progress_count);
                }
                entry
            })
            .collect();

        let mastery_point_balances: Option<Vec<serde_json::Value>> = acct_points.map(|pts| {
            pts.totals
                .into_iter()
                .filter(|t| mastery_region_matches(&t.region, &region_filter))
                .map(|t| {
                    serde_json::json!({
                        "region": t.region,
                        "spent": t.spent,
                        "earned": t.earned,
                        "available": t.earned.saturating_sub(t.spent),
                    })
                })
                .collect()
        });

        let effective_only_incomplete = only_incomplete && include_account_progress;
        let mut summary = serde_json::json!({
            "total_sources": total_sources,
            "total_insights": total_insights,
            "returned_count": sources_json.len(),
        });
        if include_account_progress {
            summary["completed_count"] = serde_json::json!(completed_count);
            summary["remaining_count"] = serde_json::json!(remaining_count);
            summary["remaining_insights_count"] = serde_json::json!(remaining_insights_count);
            summary["in_progress_count"] = serde_json::json!(in_progress_count);
            summary["not_started_count"] = serde_json::json!(not_started_count);
        }

        let mut payload = serde_json::json!({
            "region_query": trimmed_region,
            "matched_regions": matched_regions,
            "only_incomplete": effective_only_incomplete,
            "source_type": source_filter.as_str(),
            "account_progress_included": include_account_progress,
            "summary": summary,
            "categories_breakdown": categories_breakdown,
            "sources": sources_json,
        });

        if let Some(balances) = mastery_point_balances {
            payload["mastery_point_balances"] = serde_json::Value::Array(balances);
        }
        if only_incomplete && !include_account_progress {
            payload["only_incomplete_note"] = serde_json::json!(
                "only_incomplete requires account progress ('progression' scope); returning all Mastery Point sources for this region."
            );
        }
        if let Some(reason) = bits_omitted_reason {
            payload["bits_omitted_reason"] = serde_json::Value::String(reason);
        }
        if let Some(note) = account_progress_note {
            payload["account_progress_note"] = serde_json::Value::String(note);
        }
        if let Some(note) = mastery_points_note {
            payload["mastery_points_note"] = serde_json::Value::String(note);
        }

        Ok(payload)
    }

    /// Get all legendary items unlocked in the account's Legendary Armory with copy counts,
    /// max counts, and resolved item types/subtypes.
    pub async fn get_legendary_armory(
        &self,
        api_key: &str,
        category: Option<&str>,
        query: Option<&str>,
        force_refresh: bool,
    ) -> Result<serde_json::Value> {
        self.ensure_permissions(api_key, &["inventories", "unlocks"], force_refresh)
            .await?;

        let (armory_res, defs_res) = tokio::join!(
            self.get_account_json::<Vec<AccountLegendaryArmoryEntry>>(
                "/account/legendaryarmory",
                api_key,
                force_refresh,
            ),
            self.get_cached_static_json::<Vec<LegendaryArmoryDef>>(
                "legendaryarmory_all",
                "/legendaryarmory?ids=all",
                STATIC_DEF_TTL_SECS,
                false,
            ),
        );

        let armory_entries = armory_res?;
        let mut definitions_note: Option<String> = None;
        let max_count_map: HashMap<u64, u32> = match defs_res {
            Ok(defs) => defs.into_iter().map(|d| (d.id, d.max_count)).collect(),
            Err(err) => {
                tracing::warn!(error = %err, "Failed to fetch /legendaryarmory?ids=all");
                definitions_note = Some(format!(
                    "Could not load Legendary Armory max_count limits: {err}"
                ));
                HashMap::new()
            }
        };

        let item_ids: Vec<u64> = armory_entries.iter().map(|e| e.id).collect();
        let items_map = self.get_items_by_ids(&item_ids).await?;

        let category_needle = category
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(normalize_category_token);
        let query_filter = query
            .map(|q| q.trim().to_lowercase())
            .filter(|q| !q.is_empty());
        let query_id: Option<u64> = query_filter.as_deref().and_then(|q| q.parse::<u64>().ok());

        let mut total_copies: u64 = 0;
        let mut by_type: BTreeMap<String, usize> = BTreeMap::new();
        let mut rows: Vec<(String, String, String, u64, serde_json::Value)> = Vec::new();

        for entry in &armory_entries {
            total_copies += u64::from(entry.count);
            let item = items_map.get(&entry.id);
            let name = item
                .map(|i| i.name.as_str())
                .unwrap_or("Unknown");
            let item_type = item
                .map(|i| i.item_type.as_str())
                .filter(|t| !t.is_empty())
                .unwrap_or("Unknown");
            let subtype = item.and_then(item_subtype);
            let weight_class = item.and_then(item_weight_class);

            *by_type.entry(item_type.to_string()).or_insert(0) += 1;

            if let Some(ref needle) = category_needle
                && !legendary_armory_category_matches(item_type, subtype, weight_class, needle)
            {
                continue;
            }

            if let Some(ref qf) = query_filter {
                let matches = name.to_lowercase().contains(qf)
                    || item_type.to_lowercase().contains(qf)
                    || subtype.map(|s| s.to_lowercase().contains(qf)).unwrap_or(false)
                    || weight_class
                        .map(|w| w.to_lowercase().contains(qf))
                        .unwrap_or(false)
                    || query_id == Some(entry.id);
                if !matches {
                    continue;
                }
            }

            let max_count = max_count_map.get(&entry.id).copied();
            let fully_maxed = max_count.map(|max| max > 0 && entry.count >= max);

            let mut item_json = serde_json::json!({
                "item_id": entry.id,
                "name": name,
                "type": item_type,
                "subtype": subtype,
                "count": entry.count,
                "max_count": max_count,
                "fully_maxed": fully_maxed,
            });
            if let Some(wc) = weight_class {
                item_json["weight_class"] = serde_json::Value::String(wc.to_string());
            }

            rows.push((
                item_type.to_string(),
                subtype.unwrap_or_default().to_string(),
                name.to_string(),
                entry.id,
                item_json,
            ));
        }

        rows.sort_by(|a, b| {
            a.0.cmp(&b.0)
                .then_with(|| a.1.cmp(&b.1))
                .then_with(|| a.2.cmp(&b.2))
                .then_with(|| a.3.cmp(&b.3))
        });

        let items: Vec<serde_json::Value> = rows.into_iter().map(|r| r.4).collect();

        let mut payload = serde_json::json!({
            "summary": {
                "total_unlocked_items": armory_entries.len(),
                "total_copies": total_copies,
                "matched_items": items.len(),
                "by_type": by_type,
            },
            "items": items,
        });
        if let Some(note) = definitions_note {
            payload["definitions_note"] = serde_json::Value::String(note);
        }

        Ok(payload)
    }
}

fn item_subtype(item: &ItemInfo) -> Option<&str> {
    item.details
        .as_ref()
        .and_then(|d| d.get("type"))
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
}

fn item_weight_class(item: &ItemInfo) -> Option<&str> {
    item.details
        .as_ref()
        .and_then(|d| d.get("weight_class"))
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
}

fn format_character_equipment_entry(
    eq: &CharacterEquipment,
    items_map: &HashMap<u64, ItemInfo>,
) -> serde_json::Value {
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
    let mut entry = serde_json::json!({
        "slot": eq.slot,
        "item_id": eq.id,
        "name": item.map(|i| i.name.as_str()).unwrap_or("Unknown"),
        "type": item.map(|i| i.item_type.as_str()).unwrap_or(""),
        "subtype": item.and_then(item_subtype),
        "rarity": item.map(|i| i.rarity.as_str()).unwrap_or(""),
        "upgrades": upgrades,
        "infusions": infusions,
        "selected_stats": eq.stats,
    });
    if let Some(ref loc) = eq.location {
        entry["location"] = serde_json::Value::String(loc.clone());
    }
    entry
}

fn normalize_category_token(raw: &str) -> String {
    let mut norm: String = raw
        .trim()
        .to_lowercase()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .collect();
    // Normalize common plurals and aliases used in GW2 Legendary Armory queries.
    if norm.ends_with('s') && norm.len() > 3 && !norm.ends_with("ss") {
        // Keep exact subtypes like "focus" and plural armor slots untouched.
        if norm != "focus"
            && norm != "leggings"
            && norm != "shoulders"
            && norm != "boots"
            && norm != "gloves"
        {
            norm.pop();
        }
    }
    match norm.as_str() {
        "backpack" | "backpiece" | "backitem" => "back".to_string(),
        "upgrade" | "upgradecomponent" => "upgradecomponent".to_string(),
        "accessories" | "accessorie" => "accessory".to_string(),
        "stave" | "staff" => "staff".to_string(),
        "torche" | "torch" => "torch".to_string(),
        "foci" | "focuse" | "focus" => "focus".to_string(),
        "spear" => "harpoon".to_string(),
        "harpoongun" => "speargun".to_string(),
        "helmet" => "helm".to_string(),
        "chest" => "coat".to_string(),
        "pant" | "legging" => "leggings".to_string(),
        "boot" => "boots".to_string(),
        "glove" => "gloves".to_string(),
        "shoulder" => "shoulders".to_string(),
        "aquabreather" | "breather" => "helmaquatic".to_string(),
        _ => norm,
    }
}

fn legendary_armory_category_matches(
    item_type: &str,
    subtype: Option<&str>,
    weight_class: Option<&str>,
    needle: &str,
) -> bool {
    if needle.is_empty() {
        return false;
    }
    if normalize_category_token(item_type) == needle {
        return true;
    }
    if let Some(st) = subtype
        && normalize_category_token(st) == needle
    {
        return true;
    }
    if let Some(wc) = weight_class
        && normalize_category_token(wc) == needle
    {
        return true;
    }
    false
}

fn secs_until_next_utc_midnight(now: DateTime<Utc>) -> i64 {
    let elapsed = i64::from(now.num_seconds_from_midnight());
    (86_400 - elapsed).max(1)
}

fn normalize_wizards_vault_listing_type(raw: Option<&str>) -> Result<Option<&'static str>> {
    let Some(val) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    if val.eq_ignore_ascii_case("featured") {
        Ok(Some("Featured"))
    } else if val.eq_ignore_ascii_case("normal") {
        Ok(Some("Normal"))
    } else if val.eq_ignore_ascii_case("legacy") {
        Ok(Some("Legacy"))
    } else {
        Err(CoreError::Other(format!(
            "Unsupported listing_type '{val}'. Supported: Featured, Normal, Legacy."
        )))
    }
}

fn wizards_vault_listing_type_rank(listing_type: &str) -> u8 {
    if listing_type.eq_ignore_ascii_case("featured") {
        0
    } else if listing_type.eq_ignore_ascii_case("normal") {
        1
    } else if listing_type.eq_ignore_ascii_case("legacy") {
        2
    } else {
        3
    }
}

fn is_vault_listing_sold_out(entry: &WizardsVaultShopListing) -> bool {
    entry
        .purchase_limit
        .map(|limit| entry.purchased.unwrap_or(0) >= limit)
        .unwrap_or(false)
}

fn parse_daily_fractal_tier(name: &str) -> Option<(u32, String)> {
    let trimmed = name.trim();
    let rest = trimmed.strip_prefix("Daily Tier ")?;
    let mut parts = rest.splitn(2, ' ');
    let tier: u32 = parts.next()?.parse().ok()?;
    let fractal = parts.next()?.trim();
    if fractal.is_empty() {
        return None;
    }
    Some((tier, fractal.to_string()))
}

fn parse_recommended_fractal_scale(name: &str) -> Option<u32> {
    let lower = name.to_lowercase();
    if !lower.contains("recommended fractal") {
        return None;
    }
    let idx = lower.find("scale")?;
    let after = lower[idx + "scale".len()..].trim();
    let digits: String = after
        .chars()
        .skip_while(|c| !c.is_ascii_digit())
        .take_while(|c| c.is_ascii_digit())
        .collect();
    if digits.is_empty() {
        return None;
    }
    digits.parse().ok()
}

#[derive(Debug, Default, PartialEq, Eq)]
struct DailyWeeklyCategorySelection {
    world_bosses: bool,
    map_chests: bool,
    daily_crafting: bool,
    dungeons: bool,
    raids: bool,
}

impl DailyWeeklyCategorySelection {
    fn parse<S: AsRef<str>>(categories: &[S]) -> Result<Self> {
        if categories.is_empty() {
            return Ok(Self {
                world_bosses: true,
                map_chests: true,
                daily_crafting: true,
                dungeons: true,
                raids: true,
            });
        }
        if categories.len() > MAX_DAILY_WEEKLY_CATEGORIES_INPUT {
            return Err(CoreError::Other(format!(
                "Too many category filters (max {MAX_DAILY_WEEKLY_CATEGORIES_INPUT}). Supported: worldbosses, mapchests, dailycrafting, dungeons, raids."
            )));
        }

        let mut sel = Self::default();
        for raw in categories {
            let trimmed = raw.as_ref().trim();
            if trimmed.is_empty() {
                return Err(CoreError::Other(
                    "Invalid empty category filter. Supported: worldbosses, mapchests, dailycrafting, dungeons, raids."
                        .to_string(),
                ));
            }
            let normalized = trimmed.to_lowercase().replace(['_', '-', ' '], "");
            match normalized.as_str() {
                "worldbosses" => sel.world_bosses = true,
                "mapchests" => sel.map_chests = true,
                "dailycrafting" => sel.daily_crafting = true,
                "dungeons" => sel.dungeons = true,
                "raids" => sel.raids = true,
                _ => {
                    return Err(CoreError::Other(format!(
                        "Unsupported category '{trimmed}'. Supported: worldbosses, mapchests, dailycrafting, dungeons, raids."
                    )));
                }
            }
        }
        Ok(sel)
    }
}

fn summarize_id_checklist(
    reset: &str,
    catalog_ids: &[String],
    completed_ids: &[String],
) -> serde_json::Value {
    let completed_set: HashSet<&str> = completed_ids.iter().map(String::as_str).collect();
    let mut all_set: HashSet<&str> = catalog_ids.iter().map(String::as_str).collect();
    for id in &completed_set {
        all_set.insert(*id);
    }

    let mut completed: Vec<&str> = completed_set.iter().copied().collect();
    completed.sort_unstable();
    let mut remaining: Vec<&str> = all_set
        .iter()
        .copied()
        .filter(|id| !completed_set.contains(id))
        .collect();
    remaining.sort_unstable();

    serde_json::json!({
        "reset": reset,
        "completed_count": completed.len(),
        "total_count": all_set.len(),
        "completed": completed,
        "remaining": remaining,
    })
}

fn summarize_dungeon_progress(
    dungeons: &[DungeonDef],
    completed_paths: &[String],
) -> serde_json::Value {
    let completed_set: HashSet<&str> = completed_paths.iter().map(String::as_str).collect();
    let mut catalog_ids: HashSet<&str> = HashSet::new();
    let mut total_paths = 0usize;
    let mut dungeon_summaries = Vec::new();

    for dungeon in dungeons {
        let mut done = Vec::new();
        let mut remaining = Vec::new();
        for path in &dungeon.paths {
            catalog_ids.insert(path.id.as_str());
            total_paths += 1;
            let entry = serde_json::json!({
                "id": path.id,
                "type": path.path_type,
            });
            if completed_set.contains(path.id.as_str()) {
                done.push(entry);
            } else {
                remaining.push(entry);
            }
        }
        dungeon_summaries.push(serde_json::json!({
            "id": dungeon.id,
            "completed_paths": done,
            "remaining_paths": remaining,
        }));
    }

    let mut unlisted_completed: Vec<&str> = completed_set
        .iter()
        .copied()
        .filter(|id| !catalog_ids.contains(id))
        .collect();
    unlisted_completed.sort_unstable();
    total_paths += unlisted_completed.len();

    let mut sorted_done: Vec<&str> = completed_set.into_iter().collect();
    sorted_done.sort_unstable();

    let mut out = serde_json::json!({
        "reset": "daily",
        "completed_paths_count": sorted_done.len(),
        "total_paths_count": total_paths,
        "completed_paths": sorted_done,
        "dungeons": dungeon_summaries,
    });
    if !unlisted_completed.is_empty() {
        out["unlisted_completed"] = serde_json::json!(unlisted_completed);
    }
    out
}

fn summarize_raid_progress(raids: &[RaidDef], completed_encounters: &[String]) -> serde_json::Value {
    let completed_set: HashSet<&str> = completed_encounters.iter().map(String::as_str).collect();
    let mut catalog_ids: HashSet<&str> = HashSet::new();
    let mut total_encounters = 0usize;
    let mut raid_summaries = Vec::new();

    for raid in raids {
        let mut wing_summaries = Vec::new();
        for wing in &raid.wings {
            let mut done = Vec::new();
            let mut remaining = Vec::new();
            for ev in &wing.events {
                catalog_ids.insert(ev.id.as_str());
                total_encounters += 1;
                let entry = serde_json::json!({
                    "id": ev.id,
                    "type": ev.event_type,
                });
                if completed_set.contains(ev.id.as_str()) {
                    done.push(entry);
                } else {
                    remaining.push(entry);
                }
            }
            wing_summaries.push(serde_json::json!({
                "id": wing.id,
                "completed_encounters": done,
                "remaining_encounters": remaining,
            }));
        }
        raid_summaries.push(serde_json::json!({
            "id": raid.id,
            "wings": wing_summaries,
        }));
    }

    let mut unlisted_completed: Vec<&str> = completed_set
        .iter()
        .copied()
        .filter(|id| !catalog_ids.contains(id))
        .collect();
    unlisted_completed.sort_unstable();
    total_encounters += unlisted_completed.len();

    let mut sorted_done: Vec<&str> = completed_set.into_iter().collect();
    sorted_done.sort_unstable();

    let mut out = serde_json::json!({
        "reset": "weekly",
        "completed_encounters_count": sorted_done.len(),
        "total_encounters_count": total_encounters,
        "completed_encounters": sorted_done,
        "raids": raid_summaries,
    });
    if !unlisted_completed.is_empty() {
        out["unlisted_completed"] = serde_json::json!(unlisted_completed);
    }
    out
}

fn mastery_region_alias(region: &str) -> Option<&'static str> {
    match region.trim().to_lowercase().as_str() {
        "tyria" | "central tyria" | "core" => Some("central tyria"),
        "maguuma" | "heart of thorns" | "hot" => Some("heart of thorns"),
        "desert" | "path of fire" | "pof" => Some("path of fire"),
        "tundra" | "icebrood saga" | "ibs" => Some("icebrood saga"),
        "jade" | "end of dragons" | "eod" => Some("end of dragons"),
        "sky" | "secrets of the obscure" | "soto" => Some("secrets of the obscure"),
        "wild" | "janthir wilds" | "jw" => Some("janthir wilds"),
        "magic" | "visions of eternity" | "voe" => Some("visions of eternity"),
        _ => None,
    }
}

fn mastery_region_matches(api_region: &str, filter_lower: &str) -> bool {
    let region_lower = api_region.to_lowercase();
    if region_lower.contains(filter_lower) {
        return true;
    }
    if let Some(alias) = mastery_region_alias(api_region)
        && alias.contains(filter_lower)
    {
        return true;
    }
    if let (Some(a1), Some(a2)) = (
        mastery_region_alias(api_region),
        mastery_region_alias(filter_lower),
    ) && a1 == a2
    {
        return true;
    }
    false
}

fn has_mastery_point_reward(def: &AchievementDef) -> bool {
    def.rewards.iter().any(|r| r.reward_type == "Mastery")
}

fn is_mastery_insight(def: &AchievementDef) -> bool {
    let max_tier_count = def.tiers.iter().map(|t| t.count).max().unwrap_or(0);
    if def.bits.len() > 1 || max_tier_count > 1 {
        return false;
    }
    let name_lower = def.name.to_lowercase();
    let req_lower = def.requirement.to_lowercase();
    name_lower.contains("insight:")
        || req_lower.contains("mastery insight")
        || (name_lower.contains("insight") && req_lower.contains("commune"))
}

fn compute_achievement_progress_bps(
    def: &AchievementDef,
    prog: Option<&AccountAchievement>,
    earned: bool,
) -> u32 {
    if earned {
        return 1000;
    }
    let Some(p) = prog else {
        return 0;
    };
    if let (Some(cur), Some(max)) = (p.current, p.max)
        && max > 0
    {
        let clamped = cur.min(max) as u128;
        let denom = max as u128;
        return ((clamped * 1000 + denom / 2) / denom) as u32;
    }
    if !def.bits.is_empty() && !p.bits.is_empty() {
        let tier_target = def.tiers.iter().map(|t| t.count).max().unwrap_or(0);
        let target = if tier_target > 0 {
            tier_target
        } else {
            def.bits.len() as u64
        };
        if target > 0 {
            let done = (p.bits.len() as u64).min(target) as u128;
            let denom = target as u128;
            return ((done * 1000 + denom / 2) / denom) as u32;
        }
    }
    0
}

fn remaining_achievement_steps(
    def: &AchievementDef,
    prog: Option<&AccountAchievement>,
    earned: bool,
) -> u64 {
    if earned {
        return 0;
    }
    if let Some(p) = prog
        && let (Some(cur), Some(max)) = (p.current, p.max)
        && max > 0
    {
        return max.saturating_sub(cur);
    }
    let tier_target = def.tiers.iter().map(|t| t.count).max().unwrap_or(0);
    let target = if tier_target > 0 {
        tier_target
    } else {
        def.bits.len() as u64
    };
    if target > 0 {
        let done = prog.map(|p| p.bits.len() as u64).unwrap_or(0);
        return target.saturating_sub(done);
    }
    u64::MAX
}

fn filter_wallet_entries<S: AsRef<str>>(
    wallet: &[WalletEntry],
    currencies: &HashMap<u64, CurrencyInfo>,
    filters: &[S],
) -> Vec<serde_json::Value> {
    let needles: Vec<String> = filters
        .iter()
        .map(|f| f.as_ref().trim().to_lowercase())
        .filter(|f| !f.is_empty())
        .collect();

    let mut out = Vec::new();
    for entry in wallet {
        if entry.value == 0 && needles.is_empty() {
            continue;
        }
        let name = currencies
            .get(&entry.id)
            .map(|c| c.name.clone())
            .unwrap_or_else(|| format!("Currency #{}", entry.id));

        if !needles.is_empty() {
            let lower_name = name.to_lowercase();
            if !needles.iter().any(|q| lower_name.contains(q)) {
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
    out
}

#[derive(Debug, Default, PartialEq, Eq)]
struct OwnedLocationSelection {
    bank: bool,
    materials: bool,
    shared: bool,
    all_characters: bool,
    characters: Vec<String>,
    /// True when the caller supplied a non-empty `locations` filter.
    explicit: bool,
}

impl OwnedLocationSelection {
    fn parse<L: AsRef<str>>(locations: &[L], include_characters: bool) -> Result<Self> {
        if locations.is_empty() {
            return Ok(Self {
                bank: true,
                materials: true,
                shared: true,
                all_characters: include_characters,
                characters: Vec::new(),
                explicit: false,
            });
        }

        const CHAR_PREFIX: &str = "character:";
        let mut selection = Self {
            explicit: true,
            ..Self::default()
        };
        let mut seen_chars: HashSet<String> = HashSet::new();

        for raw in locations {
            let trimmed = raw.as_ref().trim();
            if trimmed.is_empty() {
                return Err(CoreError::Other(
                    "Invalid empty location filter. Supported: bank, materials, shared, characters, or character:<name>."
                        .to_string(),
                ));
            }

            if trimmed.eq_ignore_ascii_case("bank") {
                selection.bank = true;
            } else if trimmed.eq_ignore_ascii_case("materials") {
                selection.materials = true;
            } else if trimmed.eq_ignore_ascii_case("shared") {
                selection.shared = true;
            } else if trimmed.eq_ignore_ascii_case("characters") {
                selection.all_characters = true;
            } else if trimmed.len() >= CHAR_PREFIX.len()
                && trimmed.is_char_boundary(CHAR_PREFIX.len())
                && trimmed[..CHAR_PREFIX.len()].eq_ignore_ascii_case(CHAR_PREFIX)
            {
                let name = trimmed[CHAR_PREFIX.len()..].trim();
                if name.is_empty() {
                    return Err(CoreError::Other(
                        "Invalid location 'character:' — expected a character name after 'character:' (e.g. 'character:Gunnar')."
                            .to_string(),
                    ));
                }
                if seen_chars.insert(name.to_lowercase()) {
                    selection.characters.push(name.to_string());
                }
            } else {
                return Err(CoreError::Other(format!(
                    "Unsupported location '{trimmed}'. Supported: bank, materials, shared, characters, or character:<name>."
                )));
            }
        }

        // Fetching /characters?ids=all already includes every character's bags;
        // drop individual character entries to avoid redundant requests and double-counting.
        if selection.all_characters {
            selection.characters.clear();
        }

        Ok(selection)
    }

    fn requires_characters_permission(&self) -> bool {
        self.explicit && (self.all_characters || !self.characters.is_empty())
    }
}

fn accumulate_character_bags(
    counts: &mut HashMap<u64, BTreeMap<String, u64>>,
    loc: &str,
    bags: Vec<Option<CharacterBag>>,
) {
    for bag in bags.into_iter().flatten() {
        for slot in bag.inventory.into_iter().flatten() {
            *counts
                .entry(slot.id)
                .or_default()
                .entry(loc.to_string())
                .or_insert(0) += slot.count;
        }
    }
}

fn build_owned_item_match(
    item_id: u64,
    loc_map: &BTreeMap<String, u64>,
    info: Option<&ItemInfo>,
) -> OwnedItemMatch {
    let name = info
        .map(|i| i.name.clone())
        .unwrap_or_else(|| format!("Unknown Item #{item_id}"));
    let total_count: u64 = loc_map.values().sum();
    let locations = loc_map
        .iter()
        .map(|(location, &count)| OwnedItemLocation {
            location: location.clone(),
            count,
        })
        .collect();

    OwnedItemMatch {
        item_id,
        name,
        rarity: info.map(|i| i.rarity.clone()).unwrap_or_default(),
        item_type: info.map(|i| i.item_type.clone()).unwrap_or_default(),
        total_count,
        locations,
    }
}

struct IndexedOwnedItem<'a> {
    item_id: u64,
    loc_map: &'a BTreeMap<String, u64>,
    info: Option<&'a ItemInfo>,
    lower_name: String,
}

fn match_owned_items_batch<S: AsRef<str>>(
    counts: &HashMap<u64, BTreeMap<String, u64>>,
    items_map: &HashMap<u64, ItemInfo>,
    queries: &[S],
) -> Vec<OwnedItemQueryResult> {
    let has_text_queries = queries
        .iter()
        .any(|q| q.as_ref().trim().parse::<u64>().is_err());

    // Precompute lowercased item names once across all text queries so we avoid
    // O(|Q| * |C|) string allocations on accounts with thousands of owned items.
    let indexed_items: Vec<IndexedOwnedItem<'_>> = if has_text_queries {
        counts
            .iter()
            .map(|(&item_id, loc_map)| {
                let info = items_map.get(&item_id);
                let lower_name = info
                    .map(|i| i.name.to_lowercase())
                    .unwrap_or_else(|| format!("unknown item #{item_id}"));
                IndexedOwnedItem {
                    item_id,
                    loc_map,
                    info,
                    lower_name,
                }
            })
            .collect()
    } else {
        Vec::new()
    };

    queries
        .iter()
        .map(|raw_query| {
            let query = raw_query.as_ref().to_string();
            let trimmed = query.trim();

            let mut matches = if let Ok(target_id) = trimmed.parse::<u64>() {
                counts
                    .get(&target_id)
                    .map(|loc_map| {
                        vec![build_owned_item_match(
                            target_id,
                            loc_map,
                            items_map.get(&target_id),
                        )]
                    })
                    .unwrap_or_default()
            } else {
                let needle = trimmed.to_lowercase();
                let mut matched = Vec::new();
                for entry in &indexed_items {
                    if needle.is_empty() || entry.lower_name.contains(&needle) {
                        matched.push(build_owned_item_match(
                            entry.item_id,
                            entry.loc_map,
                            entry.info,
                        ));
                    }
                }
                matched
            };

            matches.sort_by(|a, b| {
                b.total_count
                    .cmp(&a.total_count)
                    .then_with(|| a.name.cmp(&b.name))
                    .then_with(|| a.item_id.cmp(&b.item_id))
            });
            matches.truncate(40);
            let match_count = matches.len();
            OwnedItemQueryResult {
                query,
                match_count,
                matches,
            }
        })
        .collect()
}

fn is_repeatable_achievement(def: &AchievementDef) -> bool {
    def.flags.iter().any(|f| f == "Repeatable")
}

fn normalized_point_cap(def: &AchievementDef) -> Option<u32> {
    def.point_cap
        .filter(|&cap| cap > 0)
        .and_then(|cap| u32::try_from(cap).ok())
}

fn should_include_bits(
    def: &AchievementDef,
    prog: Option<&AccountAchievement>,
    include_bits: bool,
) -> bool {
    if !include_bits || def.bits.is_empty() {
        return false;
    }
    if is_achievement_fully_complete(def, prog) {
        return false;
    }
    true
}

/// Compute `(earned_points, remaining_points)` for an achievement given optional account progress.
/// Returns `remaining_points = None` only for uncapped repeatable achievements with non-zero AP.
fn compute_achievement_points(
    def: &AchievementDef,
    prog: Option<&AccountAchievement>,
) -> (u32, Option<u32>) {
    let max_per_completion: u32 = def
        .tiers
        .iter()
        .fold(0u32, |acc, t| acc.saturating_add(t.points));
    let is_repeatable = is_repeatable_achievement(def);
    let point_cap = normalized_point_cap(def);

    let earned = match prog {
        None => 0,
        Some(p) => {
            let cur = p.current.unwrap_or(0);
            let tier_points_for_cur: u32 = def
                .tiers
                .iter()
                .filter(|t| cur >= t.count)
                .fold(0u32, |acc, t| acc.saturating_add(t.points));

            if is_repeatable {
                if let Some(repeats) = p.repeated {
                    // When GW2 reports current == max (or >= highest tier) alongside repeated > 0,
                    // that completed cycle is already counted in `repeated`.
                    let max_tier_count = def.tiers.iter().map(|t| t.count).max().unwrap_or(0);
                    let cycle_already_counted = repeats > 0
                        && max_tier_count > 0
                        && cur >= max_tier_count
                        && p.max.is_none_or(|m| m == 0 || cur >= m);
                    let in_progress_points = if cycle_already_counted {
                        0
                    } else {
                        tier_points_for_cur
                    };
                    let raw = repeats
                        .saturating_mul(max_per_completion)
                        .saturating_add(in_progress_points);
                    match point_cap {
                        Some(cap) => raw.min(cap),
                        None => raw,
                    }
                } else if p.done {
                    let raw = max_per_completion;
                    match point_cap {
                        Some(cap) => raw.min(cap),
                        None => raw,
                    }
                } else {
                    match point_cap {
                        Some(cap) => tier_points_for_cur.min(cap),
                        None => tier_points_for_cur,
                    }
                }
            } else if p.done {
                max_per_completion
            } else {
                tier_points_for_cur.min(max_per_completion)
            }
        }
    };

    let remaining = if is_repeatable {
        if let Some(cap) = point_cap {
            Some(cap.saturating_sub(earned))
        } else if max_per_completion == 0 {
            Some(0)
        } else {
            None
        }
    } else {
        Some(max_per_completion.saturating_sub(earned))
    };

    (earned, remaining)
}

fn is_achievement_fully_complete(
    def: &AchievementDef,
    prog: Option<&AccountAchievement>,
) -> bool {
    let Some(p) = prog else {
        return false;
    };
    if is_repeatable_achievement(def) {
        if normalized_point_cap(def).is_some() {
            let (_, remaining) = compute_achievement_points(def, Some(p));
            matches!(remaining, Some(0))
        } else {
            let max_per_completion: u32 = def
                .tiers
                .iter()
                .fold(0u32, |acc, t| acc.saturating_add(t.points));
            if max_per_completion == 0 {
                p.done || p.repeated.unwrap_or(0) > 0
            } else {
                false
            }
        }
    } else {
        p.done
    }
}

fn collect_matched_achievement_defs<'a, S: AsRef<str>>(
    defs_by_id: &'a HashMap<u64, AchievementDef>,
    tracked_defs: &'a [AchievementDef],
    queries: &[S],
) -> Vec<&'a AchievementDef> {
    let mut seen = HashSet::new();
    let mut matched = Vec::new();
    for raw_query in queries {
        let trimmed = raw_query.as_ref().trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Ok(id) = trimmed.parse::<u64>() {
            if let Some(def) = defs_by_id.get(&id)
                && seen.insert(def.id)
            {
                matched.push(def);
            }
        } else {
            let needle = trimmed.to_lowercase();
            let mut count = 0usize;
            for def in tracked_defs {
                if def.name.to_lowercase().contains(&needle)
                    || def.description.to_lowercase().contains(&needle)
                    || def.requirement.to_lowercase().contains(&needle)
                {
                    if seen.insert(def.id) {
                        matched.push(def);
                    }
                    count += 1;
                    if count >= 20 {
                        break;
                    }
                }
            }
        }
    }
    matched
}

fn match_achievements_batch<S: AsRef<str>>(
    progress_map: &HashMap<u64, AccountAchievement>,
    defs_by_id: &HashMap<u64, AchievementDef>,
    tracked_defs: &[AchievementDef],
    queries: &[S],
    include_bits: bool,
    known_defs: &HashMap<u64, AchievementDef>,
    ctx: &AchievementResolutionContext,
) -> Vec<AchievementQueryResult> {
    queries
        .iter()
        .map(|raw_query| {
            let query = raw_query.as_ref().to_string();
            let trimmed = query.trim();

            let matches = if trimmed.is_empty() {
                Vec::new()
            } else if let Ok(id) = trimmed.parse::<u64>() {
                defs_by_id
                    .get(&id)
                    .map(|def| {
                        vec![format_achievement_status(
                            def,
                            progress_map.get(&def.id),
                            true,
                            include_bits,
                            Some(progress_map),
                            known_defs,
                            ctx,
                        )]
                    })
                    .unwrap_or_default()
            } else {
                let needle = trimmed.to_lowercase();
                let mut matched = Vec::new();
                for def in tracked_defs {
                    if def.name.to_lowercase().contains(&needle)
                        || def.description.to_lowercase().contains(&needle)
                        || def.requirement.to_lowercase().contains(&needle)
                    {
                        matched.push(format_achievement_status(
                            def,
                            progress_map.get(&def.id),
                            true,
                            include_bits,
                            Some(progress_map),
                            known_defs,
                            ctx,
                        ));
                        if matched.len() >= 20 {
                            break;
                        }
                    }
                }
                matched
            };

            let match_count = matches.len();
            AchievementQueryResult {
                query,
                match_count,
                matches,
            }
        })
        .collect()
}

fn format_achievement_status(
    def: &AchievementDef,
    prog: Option<&AccountAchievement>,
    include_account_progress: bool,
    include_bits: bool,
    progress_map: Option<&HashMap<u64, AccountAchievement>>,
    known_defs: &HashMap<u64, AchievementDef>,
    ctx: &AchievementResolutionContext,
) -> serde_json::Value {
    let is_repeatable = is_repeatable_achievement(def);
    let max_points_per_completion: u32 = def
        .tiers
        .iter()
        .fold(0u32, |acc, t| acc.saturating_add(t.points));
    let point_cap = normalized_point_cap(def);
    let ach_type = if def.achievement_type.is_empty() {
        "Default"
    } else {
        def.achievement_type.as_str()
    };

    let mut obj = serde_json::json!({
        "id": def.id,
        "name": def.name,
        "description": def.description,
        "requirement": def.requirement,
        "type": ach_type,
        "flags": def.flags,
        "repeatable": is_repeatable,
        "tiers": def.tiers,
        "max_points_per_completion": max_points_per_completion,
        "total_bits_count": def.bits.len(),
    });

    if let Some(cap) = point_cap {
        obj["point_cap"] = serde_json::json!(cap);
    }
    if !def.locked_text.is_empty() {
        obj["locked_text"] = serde_json::Value::String(def.locked_text.clone());
    }

    if include_account_progress {
        let all_bits_implicitly_done = prog.is_some_and(|p| {
            p.done && !is_repeatable && p.bits.is_empty() && !def.bits.is_empty()
        });
        let completed_bits_count = if all_bits_implicitly_done {
            prog.and_then(|p| p.max)
                .and_then(|m| usize::try_from(m).ok())
                .filter(|&m| m > 0)
                .map(|m| def.bits.len().min(m))
                .unwrap_or(def.bits.len())
        } else {
            prog.map(|p| p.bits.len()).unwrap_or(0)
        };
        let (earned_points, remaining_points) = compute_achievement_points(def, prog);

        obj["done"] = serde_json::json!(prog.map(|p| p.done).unwrap_or(false));
        obj["current"] = serde_json::json!(prog.and_then(|p| p.current));
        obj["max"] = serde_json::json!(prog.and_then(|p| p.max));
        obj["completed_bits_count"] = serde_json::json!(completed_bits_count);
        obj["earned_points"] = serde_json::json!(earned_points);
        obj["remaining_points"] = serde_json::json!(remaining_points);
        if let Some(repeated) = prog.and_then(|p| p.repeated) {
            obj["repeated"] = serde_json::json!(repeated);
        }
        if let Some(unlocked) = prog.and_then(|p| p.unlocked) {
            obj["unlocked"] = serde_json::json!(unlocked);
        }
    }

    if !def.prerequisites.is_empty() {
        let prereqs: Vec<serde_json::Value> = def
            .prerequisites
            .iter()
            .map(|pid| {
                let name = known_defs
                    .get(pid)
                    .or_else(|| ctx.prereq_defs.get(pid))
                    .map(|d| d.name.clone());
                let mut entry = serde_json::json!({ "id": pid });
                if let Some(n) = name {
                    entry["name"] = serde_json::Value::String(n);
                }
                if include_account_progress {
                    let done = progress_map
                        .and_then(|pm| pm.get(pid))
                        .map(|p| p.done)
                        .unwrap_or(false);
                    entry["done"] = serde_json::Value::Bool(done);
                }
                entry
            })
            .collect();
        obj["prerequisites"] = serde_json::Value::Array(prereqs);
    }

    if !def.rewards.is_empty() {
        let rewards: Vec<serde_json::Value> = def
            .rewards
            .iter()
            .map(|r| match r.reward_type.as_str() {
                "Item" => {
                    let mut entry = serde_json::json!({
                        "type": "Item",
                        "id": r.id,
                        "count": r.count.unwrap_or(1),
                    });
                    if let Some(id) = r.id
                        && let Some(item) = ctx.items.get(&id)
                    {
                        entry["name"] = serde_json::Value::String(item.name.clone());
                    }
                    entry
                }
                "Title" => {
                    let mut entry = serde_json::json!({
                        "type": "Title",
                        "id": r.id,
                    });
                    if let Some(id) = r.id
                        && let Some(name) = ctx.titles.get(&id)
                    {
                        entry["name"] = serde_json::Value::String(name.clone());
                    }
                    entry
                }
                "Coins" => {
                    let count = r.count.unwrap_or(0);
                    serde_json::json!({
                        "type": "Coins",
                        "count": count,
                        "formatted": format_coins(i64::try_from(count).unwrap_or(i64::MAX)),
                    })
                }
                "Mastery" => {
                    let mut entry = serde_json::json!({
                        "type": "Mastery",
                    });
                    if let Some(id) = r.id {
                        entry["id"] = serde_json::json!(id);
                    }
                    if let Some(ref region) = r.region {
                        entry["region"] = serde_json::Value::String(region.clone());
                    }
                    entry
                }
                other => {
                    let mut entry = serde_json::json!({ "type": other });
                    if let Some(id) = r.id {
                        entry["id"] = serde_json::json!(id);
                    }
                    if let Some(count) = r.count {
                        entry["count"] = serde_json::json!(count);
                    }
                    entry
                }
            })
            .collect();
        obj["rewards"] = serde_json::Value::Array(rewards);
    }

    if should_include_bits(def, prog, include_bits) {
        let completed_set: HashSet<u64> = prog
            .map(|p| p.bits.iter().copied().collect())
            .unwrap_or_default();

        let bits_json: Vec<serde_json::Value> = def
            .bits
            .iter()
            .enumerate()
            .map(|(idx, bit)| {
                let bit_type = if bit.bit_type.is_empty() {
                    "Unknown"
                } else {
                    bit.bit_type.as_str()
                };
                let mut entry = serde_json::json!({
                    "index": idx,
                    "type": bit_type,
                });
                if let Some(id) = bit.id {
                    entry["id"] = serde_json::json!(id);
                    let resolved_name = match bit.bit_type.as_str() {
                        "Item" => ctx.items.get(&id).map(|i| i.name.as_str()),
                        "Skin" => ctx.skins.get(&id).map(String::as_str),
                        "Minipet" => ctx.minis.get(&id).map(String::as_str),
                        _ => None,
                    };
                    if let Some(name) = resolved_name {
                        entry["name"] = serde_json::Value::String(name.to_string());
                    }
                }
                if let Some(ref text) = bit.text
                    && !text.is_empty()
                {
                    entry["text"] = serde_json::Value::String(text.clone());
                }
                if include_account_progress {
                    let bit_done = completed_set.contains(&(idx as u64));
                    entry["done"] = serde_json::Value::Bool(bit_done);
                }
                entry
            })
            .collect();
        obj["bits"] = serde_json::Value::Array(bits_json);
    }

    obj
}

fn encode_path_segment(segment: &str) -> String {
    let mut url = url::Url::parse("https://example.invalid").expect("static valid url");
    url.path_segments_mut()
        .expect("hierarchical url")
        .push(segment);
    url.path().trim_start_matches('/').to_string()
}

fn is_potentially_tradable(slot: &InventorySlot, item: Option<&ItemInfo>) -> bool {
    if slot.binding.is_some() {
        return false;
    }
    if let Some(info) = item {
        if info.item_type.eq_ignore_ascii_case("Junk") {
            return false;
        }
        if info
            .flags
            .iter()
            .any(|f| f == "AccountBound" || f == "SoulbindOnAcquire")
        {
            return false;
        }
    }
    true
}

fn clean_gw2_description(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut rest = raw;
    while let Some(idx) = rest.find('<') {
        out.push_str(&rest[..idx]);
        let after = &rest[idx..];
        if let Some(end) = after.find('>') {
            let tag = &after[1..end];
            let lower = tag.trim().to_ascii_lowercase();
            if lower == "br" || lower == "br/" || lower == "br /" {
                out.push(' ');
                rest = &after[end + 1..];
                continue;
            }
            if lower.starts_with("c=") || lower == "/c" {
                rest = &after[end + 1..];
                continue;
            }
        }
        out.push('<');
        rest = &rest[idx + 1..];
    }
    out.push_str(rest);

    let collapsed = out.split_whitespace().collect::<Vec<_>>().join(" ");
    const MAX_CHARS: usize = 240;
    if collapsed.chars().count() > MAX_CHARS {
        let truncated: String = collapsed.chars().take(MAX_CHARS - 3).collect();
        format!("{}...", truncated.trim_end())
    } else {
        collapsed
    }
}

#[allow(clippy::too_many_arguments)]
fn build_character_inventory_report(
    character_name: &str,
    bags: &[Option<CharacterBag>],
    items_map: &HashMap<u64, ItemInfo>,
    price_map: &HashMap<u64, TpPrice>,
    material_storage: Option<&HashMap<u64, u64>>,
    include_tp_prices: bool,
    item_type_filter: Option<&str>,
    rarity_filter: Option<&str>,
) -> serde_json::Value {
    let type_needle = item_type_filter
        .map(|s| s.trim().to_lowercase())
        .filter(|s| !s.is_empty());
    let rarity_needle = rarity_filter
        .map(|s| s.trim().to_lowercase())
        .filter(|s| !s.is_empty());

    let mut total_slots: u64 = 0;
    let mut used_slots: u64 = 0;
    let mut matched_slots: u64 = 0;
    let mut depositable_material_slots: u64 = 0;
    let mut junk_slots: u64 = 0;
    let mut total_vendor_value_copper: u64 = 0;
    let mut total_tp_sell_value_copper: u64 = 0;
    let mut total_tp_buy_value_copper: u64 = 0;
    let mut bag_count: u64 = 0;

    let mut bags_out: Vec<serde_json::Value> = Vec::new();

    for (idx, bag_opt) in bags.iter().enumerate() {
        let Some(bag) = bag_opt else {
            continue;
        };
        bag_count += 1;

        let bag_size = u64::from(bag.size);
        let bag_used = bag.inventory.iter().filter(|s| s.is_some()).count() as u64;
        let bag_free = bag_size.saturating_sub(bag_used);
        total_slots += bag_size;
        used_slots += bag_used;

        let bag_info = items_map.get(&bag.id);
        let bag_name = bag_info
            .map(|i| i.name.clone())
            .unwrap_or_else(|| format!("Bag #{}", bag.id));

        let mut items_out: Vec<serde_json::Value> = Vec::new();

        for (slot_idx, slot_opt) in bag.inventory.iter().enumerate() {
            let Some(slot) = slot_opt else {
                continue;
            };
            let info = items_map.get(&slot.id);
            let name = info
                .map(|i| i.name.clone())
                .unwrap_or_else(|| format!("Unknown Item #{}", slot.id));
            let item_type = info.map(|i| i.item_type.as_str()).unwrap_or("");
            let rarity = info.map(|i| i.rarity.as_str()).unwrap_or("");

            if let Some(ref tn) = type_needle
                && !item_type.to_lowercase().contains(tn)
            {
                continue;
            }
            if let Some(ref rn) = rarity_needle
                && !rarity.to_lowercase().contains(rn)
            {
                continue;
            }

            matched_slots += 1;
            if item_type.eq_ignore_ascii_case("Junk") {
                junk_slots += 1;
            }

            let mut entry = serde_json::Map::new();
            entry.insert("slot".into(), serde_json::json!(slot_idx + 1));
            entry.insert("item_id".into(), serde_json::json!(slot.id));
            entry.insert("name".into(), serde_json::json!(name));
            entry.insert("count".into(), serde_json::json!(slot.count));
            if let Some(charges) = slot.charges {
                entry.insert("charges".into(), serde_json::json!(charges));
            }
            entry.insert("rarity".into(), serde_json::json!(rarity));
            entry.insert("item_type".into(), serde_json::json!(item_type));

            if let Some(sub_type) = info
                .and_then(|i| i.details.as_ref())
                .and_then(|d| d.get("type"))
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
            {
                entry.insert("sub_type".into(), serde_json::json!(sub_type));
            }

            if let Some(level) = info.map(|i| i.level).filter(|&l| l > 0) {
                entry.insert("level".into(), serde_json::json!(level));
            }

            if let Some(desc) = info
                .and_then(|i| i.description.as_deref())
                .map(clean_gw2_description)
                .filter(|s| !s.is_empty())
            {
                entry.insert("description".into(), serde_json::json!(desc));
            }

            if let Some(ref binding) = slot.binding {
                entry.insert("binding".into(), serde_json::json!(binding));
            }
            if let Some(ref bound_to) = slot.bound_to {
                entry.insert("bound_to".into(), serde_json::json!(bound_to));
            }

            if let Some(info) = info {
                if !info.flags.is_empty() {
                    entry.insert("flags".into(), serde_json::json!(info.flags));
                }

                let no_sell = info.flags.iter().any(|f| f == "NoSell");
                if info.vendor_value > 0 && !no_sell {
                    let vendor_total = info.vendor_value.saturating_mul(slot.count);
                    total_vendor_value_copper =
                        total_vendor_value_copper.saturating_add(vendor_total);
                    entry.insert(
                        "vendor_value_unit_copper".into(),
                        serde_json::json!(info.vendor_value),
                    );
                    entry.insert(
                        "vendor_value_total".into(),
                        serde_json::json!(format_coins(vendor_total as i64)),
                    );
                }
            }

            if let Some(mat_map) = material_storage
                && let Some(&stored_count) = mat_map.get(&slot.id)
            {
                depositable_material_slots += 1;
                entry.insert("depositable_material".into(), serde_json::json!(true));
                entry.insert(
                    "material_storage_count".into(),
                    serde_json::json!(stored_count),
                );
            }

            if include_tp_prices
                && is_potentially_tradable(slot, info)
                && let Some(price) = price_map.get(&slot.id)
            {
                let buy_total = price.buys.unit_price.saturating_mul(slot.count);
                let sell_total = price.sells.unit_price.saturating_mul(slot.count);
                total_tp_buy_value_copper =
                    total_tp_buy_value_copper.saturating_add(buy_total);
                total_tp_sell_value_copper =
                    total_tp_sell_value_copper.saturating_add(sell_total);
                entry.insert(
                    "tp_buy_unit".into(),
                    serde_json::json!(format_coins(price.buys.unit_price as i64)),
                );
                entry.insert(
                    "tp_sell_unit".into(),
                    serde_json::json!(format_coins(price.sells.unit_price as i64)),
                );
                entry.insert(
                    "tp_sell_total".into(),
                    serde_json::json!(format_coins(sell_total as i64)),
                );
            }

            if !slot.upgrades.is_empty() {
                let upgrades: Vec<String> = slot
                    .upgrades
                    .iter()
                    .map(|id| {
                        items_map
                            .get(id)
                            .map(|i| i.name.clone())
                            .unwrap_or_else(|| format!("#{id}"))
                    })
                    .collect();
                entry.insert("upgrades".into(), serde_json::json!(upgrades));
            }
            if !slot.infusions.is_empty() {
                let infusions: Vec<String> = slot
                    .infusions
                    .iter()
                    .map(|id| {
                        items_map
                            .get(id)
                            .map(|i| i.name.clone())
                            .unwrap_or_else(|| format!("#{id}"))
                    })
                    .collect();
                entry.insert("infusions".into(), serde_json::json!(infusions));
            }

            items_out.push(serde_json::Value::Object(entry));
        }

        let mut bag_obj = serde_json::Map::new();
        bag_obj.insert("bag_index".into(), serde_json::json!(idx + 1));
        bag_obj.insert("bag_item_id".into(), serde_json::json!(bag.id));
        bag_obj.insert("bag_name".into(), serde_json::json!(bag_name));
        if let Some(desc) = bag_info
            .and_then(|i| i.description.as_deref())
            .map(clean_gw2_description)
            .filter(|s| !s.is_empty())
        {
            bag_obj.insert("bag_description".into(), serde_json::json!(desc));
        }
        bag_obj.insert("size".into(), serde_json::json!(bag.size));
        bag_obj.insert("used_slots".into(), serde_json::json!(bag_used));
        bag_obj.insert("free_slots".into(), serde_json::json!(bag_free));
        bag_obj.insert("items".into(), serde_json::Value::Array(items_out));

        bags_out.push(serde_json::Value::Object(bag_obj));
    }

    let mut summary = serde_json::Map::new();
    summary.insert("bag_count".into(), serde_json::json!(bag_count));
    summary.insert("total_slots".into(), serde_json::json!(total_slots));
    summary.insert("used_slots".into(), serde_json::json!(used_slots));
    summary.insert(
        "free_slots".into(),
        serde_json::json!(total_slots.saturating_sub(used_slots)),
    );
    summary.insert("matched_slots".into(), serde_json::json!(matched_slots));
    summary.insert(
        "depositable_material_slots".into(),
        serde_json::json!(depositable_material_slots),
    );
    summary.insert("junk_slots".into(), serde_json::json!(junk_slots));
    summary.insert(
        "total_vendor_value_copper".into(),
        serde_json::json!(total_vendor_value_copper),
    );
    summary.insert(
        "total_vendor_value".into(),
        serde_json::json!(format_coins(total_vendor_value_copper as i64)),
    );
    if include_tp_prices {
        summary.insert(
            "total_tp_buy_value_copper".into(),
            serde_json::json!(total_tp_buy_value_copper),
        );
        summary.insert(
            "total_tp_buy_value".into(),
            serde_json::json!(format_coins(total_tp_buy_value_copper as i64)),
        );
        summary.insert(
            "total_tp_sell_value_copper".into(),
            serde_json::json!(total_tp_sell_value_copper),
        );
        summary.insert(
            "total_tp_sell_value".into(),
            serde_json::json!(format_coins(total_tp_sell_value_copper as i64)),
        );
    }

    serde_json::json!({
        "character_name": character_name,
        "summary": serde_json::Value::Object(summary),
        "bags": bags_out,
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
    // Non-reversible, deterministic SHA-256 fingerprint for local TTL cache keying
    // (avoids storing raw API keys in SQLite and isolates multi-user keys in HTTP mode).
    use std::fmt::Write as _;
    let digest = ring::digest::digest(&ring::digest::SHA256, key.trim().as_bytes());
    let mut hex = String::with_capacity(digest.as_ref().len() * 2);
    for byte in digest.as_ref() {
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

fn account_cache_key(api_key: &str, path: &str) -> String {
    format!("{}:{path}", short_key_fingerprint(api_key))
}

fn format_coins_u64(copper: u64) -> String {
    format_coins(copper.min(i64::MAX as u64) as i64)
}

fn format_listing_side(
    entries: &[TpListingEntry],
    total_tiers: usize,
    total_listings: u64,
    total_quantity: u64,
    depth: usize,
) -> serde_json::Value {
    let mut cumulative: u64 = 0;
    let levels: Vec<serde_json::Value> = entries
        .iter()
        .take(depth)
        .map(|entry| {
            cumulative = cumulative.saturating_add(entry.quantity);
            serde_json::json!({
                "unit_price_copper": entry.unit_price,
                "unit_price": format_coins_u64(entry.unit_price),
                "quantity": entry.quantity,
                "listings": entry.listings,
                "cumulative_quantity": cumulative,
            })
        })
        .collect();
    let shown_tiers = levels.len();
    serde_json::json!({
        "total_tiers": total_tiers,
        "total_listings": total_listings,
        "total_quantity": total_quantity,
        "shown_tiers": shown_tiers,
        "truncated": total_tiers > shown_tiers,
        "levels": levels,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn sample_item(
        id: u64,
        name: &str,
        item_type: &str,
        rarity: &str,
        vendor_value: u64,
        flags: &[&str],
    ) -> ItemInfo {
        ItemInfo {
            id,
            name: name.to_string(),
            description: None,
            item_type: item_type.to_string(),
            rarity: rarity.to_string(),
            level: 0,
            vendor_value,
            chat_link: None,
            flags: flags.iter().map(|s| s.to_string()).collect(),
            default_skin: None,
            details: None,
        }
    }

    fn mock_item(id: u64, name: &str) -> ItemInfo {
        sample_item(id, name, "CraftingMaterial", "Exotic", 10, &[])
    }

    #[test]
    fn test_encode_path_segment_uses_percent20_for_spaces() {
        assert_eq!(encode_path_segment("Gunnar Ironbrew"), "Gunnar%20Ironbrew");
        assert_eq!(encode_path_segment("Élodie"), "%C3%89lodie");
    }

    #[test]
    fn test_clean_gw2_description_strips_markup_and_truncates() {
        let cleaned = clean_gw2_description(
            "<c=@flavor>This item only has value<br>as part of a collection.</c>",
        );
        assert_eq!(
            cleaned,
            "This item only has value as part of a collection."
        );

        let long = "a".repeat(300);
        let truncated = clean_gw2_description(&long);
        assert_eq!(truncated.len(), 240);
        assert!(truncated.ends_with("..."));
    }

    #[test]
    fn test_build_character_inventory_report_triage_and_filtering() {
        let mut items_map = HashMap::new();
        let mut bag_item = sample_item(8932, "20 Slot Invisible Bag", "Bag", "Exotic", 0, &[]);
        bag_item.description = Some("Items in this box will not appear in a sell-to-vendor list.".into());
        items_map.insert(8932, bag_item);

        let ecto = sample_item(19721, "Glob of Ectoplasm", "CraftingMaterial", "Exotic", 10, &[]);
        items_map.insert(19721, ecto);

        let junk = sample_item(24341, "Globs of Globby Goo", "Junk", "Junk", 150, &[]);
        items_map.insert(24341, junk);

        let mut bound_trophy = sample_item(
            99999,
            "Old Collection Trophy",
            "Trophy",
            "Rare",
            500,
            &["AccountBound", "NoSell"],
        );
        bound_trophy.description =
            Some("<c=@flavor>This item only has value as part of a collection.</c>".into());
        items_map.insert(99999, bound_trophy);

        let mut salvage_kit = sample_item(23040, "Basic Salvage Kit", "Tool", "Fine", 2, &["NoSell"]);
        salvage_kit.details = Some(serde_json::json!({ "type": "Salvage" }));
        items_map.insert(23040, salvage_kit);

        let mut price_map = HashMap::new();
        price_map.insert(
            19721,
            TpPrice {
                id: 19721,
                whitelisted: false,
                buys: PriceSide {
                    quantity: 500,
                    unit_price: 2500,
                },
                sells: PriceSide {
                    quantity: 300,
                    unit_price: 2700,
                },
            },
        );
        // Even if a TP price existed for a bound item, it must not be applied to bound slots.
        price_map.insert(
            99999,
            TpPrice {
                id: 99999,
                whitelisted: false,
                buys: PriceSide {
                    quantity: 1,
                    unit_price: 99999,
                },
                sells: PriceSide {
                    quantity: 1,
                    unit_price: 99999,
                },
            },
        );

        let mut material_storage = HashMap::new();
        material_storage.insert(19721, 250);

        let bags = vec![
            Some(CharacterBag {
                id: 8932,
                size: 20,
                inventory: vec![
                    Some(InventorySlot {
                        id: 19721,
                        count: 10,
                        charges: None,
                        binding: None,
                        bound_to: None,
                        upgrades: vec![],
                        infusions: vec![],
                        skin: None,
                        stats: None,
                    }),
                    None,
                    Some(InventorySlot {
                        id: 24341,
                        count: 3,
                        charges: None,
                        binding: None,
                        bound_to: None,
                        upgrades: vec![],
                        infusions: vec![],
                        skin: None,
                        stats: None,
                    }),
                    Some(InventorySlot {
                        id: 99999,
                        count: 1,
                        charges: None,
                        binding: Some("Account".into()),
                        bound_to: None,
                        upgrades: vec![],
                        infusions: vec![],
                        skin: None,
                        stats: None,
                    }),
                    Some(InventorySlot {
                        id: 23040,
                        count: 1,
                        charges: Some(17),
                        binding: None,
                        bound_to: None,
                        upgrades: vec![],
                        infusions: vec![],
                        skin: None,
                        stats: None,
                    }),
                ],
            }),
            None,
        ];

        let report = build_character_inventory_report(
            "Gunnar Ironbrew",
            &bags,
            &items_map,
            &price_map,
            Some(&material_storage),
            true,
            None,
            None,
        );

        assert_eq!(report["character_name"], "Gunnar Ironbrew");
        assert_eq!(report["summary"]["bag_count"], 1);
        assert_eq!(report["summary"]["total_slots"], 20);
        assert_eq!(report["summary"]["used_slots"], 4);
        assert_eq!(report["summary"]["free_slots"], 16);
        assert_eq!(report["summary"]["matched_slots"], 4);
        assert_eq!(report["summary"]["depositable_material_slots"], 1);
        assert_eq!(report["summary"]["junk_slots"], 1);
        // Vendor total: ecto (10 * 10 = 100) + junk (3 * 150 = 450) = 550 (NoSell items excluded)
        assert_eq!(report["summary"]["total_vendor_value_copper"], 550);
        // TP total: only unbound ecto (10 * 2700 = 27000 sell, 10 * 2500 = 25000 buy)
        assert_eq!(report["summary"]["total_tp_sell_value_copper"], 27000);
        assert_eq!(report["summary"]["total_tp_buy_value_copper"], 25000);

        let bag_items = report["bags"][0]["items"].as_array().unwrap();
        assert_eq!(bag_items.len(), 4);
        assert_eq!(bag_items[0]["depositable_material"], true);
        assert_eq!(bag_items[0]["material_storage_count"], 250);
        assert_eq!(bag_items[0]["tp_sell_total"], "2g 70s 00c");
        assert!(bag_items[2].get("tp_sell_unit").is_none());
        assert!(bag_items[2].get("vendor_value_total").is_none());
        assert_eq!(
            bag_items[2]["description"],
            "This item only has value as part of a collection."
        );
        assert_eq!(bag_items[3]["charges"], 17);
        assert_eq!(bag_items[3]["sub_type"], "Salvage");

        // Verify item_type filtering preserves overall slot summary while filtering items
        let filtered = build_character_inventory_report(
            "Gunnar Ironbrew",
            &bags,
            &items_map,
            &price_map,
            Some(&material_storage),
            true,
            Some("junk"),
            None,
        );
        assert_eq!(filtered["summary"]["total_slots"], 20);
        assert_eq!(filtered["summary"]["used_slots"], 4);
        assert_eq!(filtered["summary"]["matched_slots"], 1);
        assert_eq!(filtered["bags"][0]["items"].as_array().unwrap().len(), 1);
        assert_eq!(filtered["bags"][0]["items"][0]["name"], "Globs of Globby Goo");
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

    #[test]
    fn test_filter_wallet_entries_batch_and_empty() {
        let mut currencies = HashMap::new();
        currencies.insert(
            1,
            CurrencyInfo {
                id: 1,
                name: "Coin".into(),
                description: String::new(),
            },
        );
        currencies.insert(
            2,
            CurrencyInfo {
                id: 2,
                name: "Karma".into(),
                description: String::new(),
            },
        );
        currencies.insert(
            63,
            CurrencyInfo {
                id: 63,
                name: "Astral Acclaim".into(),
                description: String::new(),
            },
        );
        currencies.insert(
            4,
            CurrencyInfo {
                id: 4,
                name: "Gem".into(),
                description: String::new(),
            },
        );

        let wallet = vec![
            WalletEntry {
                id: 1,
                value: 123_456,
            },
            WalletEntry {
                id: 2,
                value: 50_000,
            },
            WalletEntry { id: 63, value: 850 },
            WalletEntry { id: 4, value: 0 },
        ];

        // Empty or whitespace-only filters return all non-zero currencies
        let empty: &[&str] = &[];
        let all_non_zero = filter_wallet_entries(&wallet, &currencies, empty);
        assert_eq!(all_non_zero.len(), 3);
        assert_eq!(all_non_zero[0]["name"], "Coin");
        assert_eq!(all_non_zero[0]["formatted"], "12g 34s 56c");

        let blank_only = filter_wallet_entries(&wallet, &currencies, &["   ", ""]);
        assert_eq!(blank_only.len(), 3);

        // Multiple filters match union without duplicates and include explicitly matched zero balances
        let filtered =
            filter_wallet_entries(&wallet, &currencies, &["karma", "astral", "acclaim", "gem"]);
        let names: Vec<&str> = filtered
            .iter()
            .filter_map(|v| v["name"].as_str())
            .collect();
        assert_eq!(names, vec!["Karma", "Astral Acclaim", "Gem"]);
        assert_eq!(filtered[2]["amount"], 0);
    }

    #[test]
    fn test_match_owned_items_batch_grouped_and_sorted() {
        let mut counts: HashMap<u64, BTreeMap<String, u64>> = HashMap::new();
        counts
            .entry(19721)
            .or_default()
            .insert("Material Storage".into(), 250);
        counts.entry(19721).or_default().insert("Bank".into(), 45);
        counts
            .entry(19976)
            .or_default()
            .insert("Material Storage".into(), 120);
        counts
            .entry(19977)
            .or_default()
            .insert("Character: Gunnar".into(), 10);

        let mut items_map = HashMap::new();
        items_map.insert(19721, mock_item(19721, "Glob of Ectoplasm"));
        items_map.insert(19976, mock_item(19976, "Mystic Coin"));
        items_map.insert(19977, mock_item(19977, "Mystic Clover"));

        let results = match_owned_items_batch(
            &counts,
            &items_map,
            &["mystic", "19721", "nonexistent"],
        );
        assert_eq!(results.len(), 3);

        // Query 1: "mystic" matches Mystic Coin (120) then Mystic Clover (10) sorted by count desc
        assert_eq!(results[0].query, "mystic");
        assert_eq!(results[0].match_count, 2);
        assert_eq!(results[0].matches[0].item_id, 19976);
        assert_eq!(results[0].matches[0].total_count, 120);
        assert_eq!(results[0].matches[1].item_id, 19977);
        assert_eq!(results[0].matches[1].total_count, 10);

        // Query 2: "19721" matches exact ID with aggregated locations
        assert_eq!(results[1].query, "19721");
        assert_eq!(results[1].match_count, 1);
        assert_eq!(results[1].matches[0].name, "Glob of Ectoplasm");
        assert_eq!(results[1].matches[0].total_count, 295);
        assert_eq!(results[1].matches[0].locations.len(), 2);

        // Query 3: "nonexistent" yields empty group
        assert_eq!(results[2].query, "nonexistent");
        assert_eq!(results[2].match_count, 0);
        assert!(results[2].matches.is_empty());

        // Tie-breaker: items with equal count and exact same name are sorted deterministically by item_id
        counts.entry(50002).or_default().insert("Bank".into(), 10);
        counts.entry(50001).or_default().insert("Bank".into(), 10);
        items_map.insert(50002, mock_item(50002, "Duplicate Trophy"));
        items_map.insert(50001, mock_item(50001, "Duplicate Trophy"));
        let tied = match_owned_items_batch(&counts, &items_map, &["duplicate trophy"]);
        let tied_ids: Vec<u64> = tied[0].matches.iter().map(|m| m.item_id).collect();
        assert_eq!(tied_ids, vec![50001, 50002]);
    }

    #[test]
    fn test_match_achievements_batch_mixed_id_and_text() {
        let mut progress_map = HashMap::new();
        progress_map.insert(
            100,
            AccountAchievement {
                id: 100,
                current: Some(3),
                max: Some(5),
                done: false,
                bits: vec![0, 1, 2],
                repeated: None,
                unlocked: None,
            },
        );
        progress_map.insert(
            200,
            AccountAchievement {
                id: 200,
                current: Some(1),
                max: Some(1),
                done: true,
                bits: vec![],
                repeated: None,
                unlocked: None,
            },
        );

        let def_100 = AchievementDef {
            id: 100,
            name: "Fractal Initiate".into(),
            description: "Complete fractal scales.".into(),
            requirement: "Complete 5 fractals.".into(),
            bits: vec![
                AchievementBit { bit_type: "Text".into(), id: None, text: Some("Scale 1".into()) },
                AchievementBit { bit_type: "Text".into(), id: None, text: Some("Scale 2".into()) },
                AchievementBit { bit_type: "Text".into(), id: None, text: Some("Scale 3".into()) },
                AchievementBit { bit_type: "Text".into(), id: None, text: Some("Scale 4".into()) },
                AchievementBit { bit_type: "Text".into(), id: None, text: Some("Scale 5".into()) },
            ],
            ..Default::default()
        };
        let def_200 = AchievementDef {
            id: 200,
            name: "Legendary Crafter".into(),
            description: "Forge a legendary weapon.".into(),
            requirement: "Bind a legendary weapon.".into(),
            ..Default::default()
        };
        let def_300 = AchievementDef {
            id: 300,
            name: "Untracked Fractal Master".into(),
            description: "Not started yet.".into(),
            ..Default::default()
        };

        let mut defs_by_id = HashMap::new();
        defs_by_id.insert(100, def_100.clone());
        defs_by_id.insert(300, def_300);

        let tracked_defs = vec![def_100, def_200];
        let ctx = AchievementResolutionContext::default();

        let results = match_achievements_batch(
            &progress_map,
            &defs_by_id,
            &tracked_defs,
            &["100", "300", "999999", "fractal", "legendary"],
            true,
            &defs_by_id,
            &ctx,
        );
        assert_eq!(results.len(), 5);

        // Numeric tracked ID
        assert_eq!(results[0].query, "100");
        assert_eq!(results[0].match_count, 1);
        assert_eq!(results[0].matches[0]["done"], false);
        assert_eq!(results[0].matches[0]["completed_bits_count"], 3);
        assert_eq!(results[0].matches[0]["total_bits_count"], 5);

        // Numeric untracked ID still resolves definition with done = false
        assert_eq!(results[1].query, "300");
        assert_eq!(results[1].match_count, 1);
        assert_eq!(results[1].matches[0]["name"], "Untracked Fractal Master");
        assert_eq!(results[1].matches[0]["done"], false);
        assert!(results[1].matches[0]["current"].is_null());

        // Missing numeric ID yields 0 matches
        assert_eq!(results[2].query, "999999");
        assert_eq!(results[2].match_count, 0);

        // Text query matches only tracked achievements (not untracked def 300)
        assert_eq!(results[3].query, "fractal");
        assert_eq!(results[3].match_count, 1);
        assert_eq!(results[3].matches[0]["id"], 100);

        // Second text query matches tracked achievement 200
        assert_eq!(results[4].query, "legendary");
        assert_eq!(results[4].match_count, 1);
        assert_eq!(results[4].matches[0]["id"], 200);
        assert_eq!(results[4].matches[0]["done"], true);
    }

    #[tokio::test]
    async fn test_batch_queries_empty_input_short_circuit() {
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::with_base_url(cache, "http://127.0.0.1:1").unwrap();

        let empty: &[&str] = &[];
        let owned = client
            .search_owned_items("fake-key", empty, true, empty, false)
            .await
            .unwrap();
        assert!(owned.is_empty());

        let achievements = client
            .search_achievements("fake-key", empty, true, false)
            .await
            .unwrap();
        assert!(achievements.is_empty());
    }

    #[tokio::test]
    async fn test_batch_methods_fetch_account_endpoints_once() {
        let req_log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let log_clone = req_log.clone();

        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::with_mock_responder(cache, move |path| {
            log_clone.lock().unwrap().push(path.to_string());
            match path {
                "/tokeninfo" => Ok(serde_json::json!({
                    "id": "tok-1",
                    "name": "test",
                    "permissions": ["account", "wallet", "inventories", "characters", "progression"]
                })),
                "/account/wallet" => Ok(serde_json::json!([
                    {"id": 1, "value": 250_000},
                    {"id": 2, "value": 12_000},
                    {"id": 63, "value": 450}
                ])),
                "/currencies?ids=all" => Ok(serde_json::json!([
                    {"id": 1, "name": "Coin", "description": ""},
                    {"id": 2, "name": "Karma", "description": ""},
                    {"id": 63, "name": "Astral Acclaim", "description": ""}
                ])),
                "/account/bank" => Ok(serde_json::json!([{"id": 19721, "count": 50}, null])),
                "/account/materials" => Ok(serde_json::json!([
                    {"id": 19721, "category": 5, "count": 200},
                    {"id": 19976, "category": 5, "count": 30}
                ])),
                "/account/inventory" => Ok(serde_json::json!([])),
                "/characters?ids=all" => Ok(serde_json::json!([{
                    "name": "Gunnar",
                    "race": "Norn",
                    "gender": "Male",
                    "profession": "Guardian",
                    "level": 80,
                    "bags": [{
                        "id": 8932,
                        "size": 20,
                        "inventory": [{"id": 19976, "count": 5}]
                    }]
                }])),
                p if p.starts_with("/items?ids=") => {
                    Ok(serde_json::to_value(mock_items_for_path(p)).unwrap())
                }
                "/account/achievements" => Ok(serde_json::json!([
                    {"id": 100, "current": 2, "max": 5, "done": false, "bits": [0, 1]},
                    {"id": 200, "current": 1, "max": 1, "done": true, "bits": []}
                ])),
                p if p.starts_with("/achievements?ids=") => {
                    let defs: Vec<serde_json::Value> = p
                        .strip_prefix("/achievements?ids=")
                        .unwrap_or("")
                        .split(',')
                        .filter_map(|id| id.parse::<u64>().ok())
                        .filter_map(|id| match id {
                            100 => Some(serde_json::json!({
                                "id": 100,
                                "name": "Fractal Initiate",
                                "description": "Fractals",
                                "requirement": "Do 5",
                                "bits": []
                            })),
                            200 => Some(serde_json::json!({
                                "id": 200,
                                "name": "Legendary Crafter",
                                "description": "Craft legendary",
                                "requirement": "Bind 1",
                                "bits": []
                            })),
                            300 => Some(serde_json::json!({
                                "id": 300,
                                "name": "World Boss Slayer",
                                "description": "Bosses",
                                "requirement": "Defeat bosses",
                                "bits": []
                            })),
                            _ => None,
                        })
                        .collect();
                    if defs.is_empty() {
                        Err(CoreError::ApiError {
                            status: 404,
                            message: "all ids provided are invalid".into(),
                        })
                    } else {
                        Ok(serde_json::Value::Array(defs))
                    }
                }
                other => Err(CoreError::ApiError {
                    status: 404,
                    message: format!("unexpected path: {other}"),
                }),
            }
        })
        .unwrap();

        // 1. get_wallet with multiple filters fetches /account/wallet once
        let wallet = client
            .get_wallet("test-key", &["karma", "astral"], false)
            .await
            .unwrap();
        assert_eq!(wallet.len(), 2);
        assert_eq!(
            req_log
                .lock()
                .unwrap()
                .iter()
                .filter(|p| p.as_str() == "/account/wallet")
                .count(),
            1
        );

        // 2. search_owned_items with multiple queries fetches storage endpoints once
        let no_locations: &[&str] = &[];
        let owned = client
            .search_owned_items("test-key", &["ectoplasm", "19976"], true, no_locations, false)
            .await
            .unwrap();
        assert_eq!(owned.len(), 2);
        assert_eq!(owned[0].query, "ectoplasm");
        assert_eq!(owned[0].matches[0].total_count, 250);
        assert_eq!(owned[1].query, "19976");
        assert_eq!(owned[1].matches[0].total_count, 35);
        for ep in [
            "/account/bank",
            "/account/materials",
            "/account/inventory",
            "/characters?ids=all",
        ] {
            assert_eq!(
                req_log.lock().unwrap().iter().filter(|p| p.as_str() == ep).count(),
                1,
                "Expected {ep} to be fetched exactly once"
            );
        }

        // 3. search_achievements with mixed numeric IDs + text fetches /account/achievements once
        let achs = client
            .search_achievements("test-key", &["100", "300", "999999", "legendary"], true, false)
            .await
            .unwrap();
        assert_eq!(achs.len(), 4);
        assert_eq!(achs[0].matches[0]["name"], "Fractal Initiate");
        assert_eq!(achs[0].matches[0]["done"], false);
        assert_eq!(achs[1].matches[0]["name"], "World Boss Slayer");
        assert_eq!(achs[1].matches[0]["done"], false);
        assert_eq!(achs[2].match_count, 0);
        assert_eq!(achs[3].matches[0]["name"], "Legendary Crafter");
        assert_eq!(achs[3].matches[0]["done"], true);
        assert_eq!(
            req_log
                .lock()
                .unwrap()
                .iter()
                .filter(|p| p.as_str() == "/account/achievements")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn test_batch_numeric_fast_paths_and_achievement_404() {
        let req_log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let log_clone = req_log.clone();

        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::with_mock_responder(cache, move |path| {
            log_clone.lock().unwrap().push(path.to_string());
            match path {
                "/tokeninfo" => Ok(serde_json::json!({
                    "id": "tok-2",
                    "name": "test",
                    "permissions": ["inventories", "characters", "progression"]
                })),
                "/account/bank" => Ok(serde_json::json!([{"id": 19721, "count": 50}])),
                "/account/materials" => Ok(serde_json::json!([
                    {"id": 19721, "category": 5, "count": 200},
                    {"id": 19976, "category": 5, "count": 30}
                ])),
                "/account/inventory" => Ok(serde_json::json!([])),
                "/characters?ids=all" => Ok(serde_json::json!([{
                    "name": "Gunnar",
                    "race": "Norn",
                    "gender": "Male",
                    "profession": "Guardian",
                    "level": 80,
                    "bags": [{
                        "id": 8932,
                        "size": 20,
                        "inventory": [{"id": 19976, "count": 5}]
                    }]
                }])),
                p if p.starts_with("/items?ids=") => {
                    Ok(serde_json::to_value(mock_items_for_path(p)).unwrap())
                }
                "/account/achievements" => Ok(serde_json::json!([
                    {"id": 100, "current": 2, "max": 5, "done": false, "bits": [0, 1]},
                    {"id": 200, "current": 1, "max": 1, "done": true, "bits": []}
                ])),
                p if p.starts_with("/achievements?ids=") => {
                    let defs: Vec<serde_json::Value> = p
                        .strip_prefix("/achievements?ids=")
                        .unwrap_or("")
                        .split(',')
                        .filter_map(|id| id.parse::<u64>().ok())
                        .filter_map(|id| match id {
                            100 => Some(serde_json::json!({
                                "id": 100,
                                "name": "Fractal Initiate",
                                "description": "Fractals",
                                "requirement": "Do 5",
                                "bits": []
                            })),
                            300 => Some(serde_json::json!({
                                "id": 300,
                                "name": "World Boss Slayer",
                                "description": "Bosses",
                                "requirement": "Defeat bosses",
                                "bits": []
                            })),
                            _ => None,
                        })
                        .collect();
                    if defs.is_empty() {
                        Err(CoreError::ApiError {
                            status: 404,
                            message: "all ids provided are invalid".into(),
                        })
                    } else {
                        Ok(serde_json::Value::Array(defs))
                    }
                }
                other => Err(CoreError::ApiError {
                    status: 404,
                    message: format!("unexpected path: {other}"),
                }),
            }
        })
        .unwrap();

        // 1. Purely numeric search_owned_items resolves only requested owned IDs (skips unrequested 19721)
        let no_locations: &[&str] = &[];
        let owned = client
            .search_owned_items("test-key", &["19976", "46738"], true, no_locations, false)
            .await
            .unwrap();
        assert_eq!(owned.len(), 2);
        assert_eq!(owned[0].match_count, 1);
        assert_eq!(owned[0].matches[0].item_id, 19976);
        assert_eq!(owned[0].matches[0].total_count, 35);
        assert_eq!(owned[1].match_count, 0);
        let item_paths: Vec<String> = req_log
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p.starts_with("/items?ids="))
            .cloned()
            .collect();
        assert_eq!(item_paths, vec!["/items?ids=19976"]);

        // 2. Purely numeric search_achievements skips resolving tracked achievement 200
        let achs = client
            .search_achievements("test-key", &["100", "300"], true, false)
            .await
            .unwrap();
        assert_eq!(achs.len(), 2);
        assert_eq!(achs[0].matches[0]["id"], 100);
        assert_eq!(achs[0].matches[0]["current"], 2);
        assert_eq!(achs[1].matches[0]["id"], 300);
        assert_eq!(achs[1].matches[0]["done"], false);
        let ach_paths: Vec<String> = req_log
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p.starts_with("/achievements?ids="))
            .cloned()
            .collect();
        assert_eq!(ach_paths, vec!["/achievements?ids=100,300"]);

        // 3. All-invalid numeric achievement chunk hits the 404 branch and returns empty matches gracefully
        let invalid = client
            .search_achievements("test-key", &["999998", "999999"], true, false)
            .await
            .unwrap();
        assert_eq!(invalid.len(), 2);
        assert_eq!(invalid[0].query, "999998");
        assert_eq!(invalid[0].match_count, 0);
        assert!(invalid[0].matches.is_empty());
        assert_eq!(invalid[1].query, "999999");
        assert_eq!(invalid[1].match_count, 0);
        assert!(invalid[1].matches.is_empty());
        assert!(
            req_log
                .lock()
                .unwrap()
                .iter()
                .any(|p| p == "/achievements?ids=999998,999999")
        );
    }

    #[tokio::test]
    async fn test_account_endpoint_cache_hit_force_refresh_and_sharing() {
        let req_log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let version = Arc::new(AtomicUsize::new(1));

        let log_clone = req_log.clone();
        let ver_clone = version.clone();
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::with_mock_responder(cache, move |path| {
            log_clone.lock().unwrap().push(path.to_string());
            let v = ver_clone.load(Ordering::SeqCst) as u64;
            match path {
                "/tokeninfo" => Ok(serde_json::json!({
                    "id": format!("tok-{v}"),
                    "name": format!("key-v{v}"),
                    "permissions": [
                        "account",
                        "wallet",
                        "inventories",
                        "characters",
                        "progression",
                        "tradingpost",
                        "unlocks"
                    ]
                })),
                "/account" => Ok(serde_json::json!({
                    "id": "acct-1",
                    "name": format!("Commander.{v:04}"),
                    "age": 3600,
                    "fractal_level": 50 + v,
                    "wvw_rank": 100
                })),
                "/account/wallet" => Ok(serde_json::json!([
                    {"id": 1, "value": 100_000 * v}
                ])),
                "/currencies?ids=all" => Ok(serde_json::json!([
                    {"id": 1, "name": "Coin", "description": ""}
                ])),
                "/account/bank" => Ok(serde_json::json!([{"id": 19721, "count": 10 * v}])),
                "/account/materials" => Ok(serde_json::json!([
                    {"id": 19721, "category": 5, "count": 100 * v}
                ])),
                "/account/inventory" => Ok(serde_json::json!([])),
                "/characters?ids=all" => Ok(serde_json::json!([{
                    "name": "Gunnar Ironbrew",
                    "race": "Norn",
                    "gender": "Male",
                    "profession": "Guardian",
                    "level": 80,
                    "bags": [{
                        "id": 8932,
                        "size": 20,
                        "inventory": [{"id": 19721, "count": 5}]
                    }]
                }])),
                "/characters/Gunnar%20Ironbrew" => Ok(serde_json::json!({
                    "name": "Gunnar Ironbrew",
                    "race": "Norn",
                    "gender": "Male",
                    "profession": "Guardian",
                    "level": 80,
                    "deaths": v
                })),
                "/characters/Gunnar%20Ironbrew/inventory" => Ok(serde_json::json!({
                    "bags": [{
                        "id": 8932,
                        "size": 20,
                        "inventory": [{"id": 19721, "count": 5 * v}]
                    }]
                })),
                "/account/wizardsvault/daily"
                | "/account/wizardsvault/weekly"
                | "/account/wizardsvault/special" => Ok(serde_json::json!({
                    "meta_progress_current": v,
                    "meta_progress_complete": 4,
                    "meta_reward_astral": 20,
                    "meta_reward_claimed": false,
                    "objectives": []
                })),
                "/commerce/transactions/current/buys"
                | "/commerce/transactions/current/sells" => Ok(serde_json::json!([])),
                "/commerce/delivery" => Ok(serde_json::json!({
                    "coins": 5000 * v,
                    "items": []
                })),
                "/account/mounts/types" => Ok(serde_json::json!(["raptor", "skyscale"])),
                "/account/dyes" => {
                    if v < 6 {
                        Ok(serde_json::json!([10]))
                    } else {
                        Ok(serde_json::json!([10, 20]))
                    }
                }
                "/colors?ids=all" => Ok(serde_json::json!([
                    {"id": 10, "name": "Abyss"},
                    {"id": 20, "name": "Shadow Abyss"}
                ])),
                "/account/skins" => {
                    if v < 6 {
                        Ok(serde_json::json!([1, 2]))
                    } else {
                        Ok(serde_json::json!([1, 2, 3]))
                    }
                }
                "/account/achievements" => Ok(serde_json::json!([
                    {"id": 100, "current": v, "max": 5, "done": false, "bits": []}
                ])),
                "/achievements?ids=100" => Ok(serde_json::json!([{
                    "id": 100,
                    "name": "Fractal Initiate",
                    "description": "Fractals",
                    "requirement": "Do 5",
                    "bits": []
                }])),
                p if p.starts_with("/items?ids=") => {
                    Ok(serde_json::to_value(mock_items_for_path(p)).unwrap())
                }
                other => Err(CoreError::ApiError {
                    status: 404,
                    message: format!("unexpected path: {other}"),
                }),
            }
        })
        .unwrap();

        let count_req = |ep: &str| {
            req_log
                .lock()
                .unwrap()
                .iter()
                .filter(|p| p.as_str() == ep)
                .count()
        };

        // 1. Account summary: miss -> hit -> force_refresh -> hit (with refreshed data)
        let s1 = client.get_account_summary("api-key-a", false).await.unwrap();
        assert_eq!(s1["fractal_level"], 51);
        assert_eq!(s1["api_key_name"], "key-v1");
        assert_eq!(count_req("/account"), 1);
        assert_eq!(count_req("/tokeninfo"), 1);

        version.store(2, Ordering::SeqCst);
        let s2 = client.get_account_summary("api-key-a", false).await.unwrap();
        assert_eq!(s2["fractal_level"], 51); // served from local cache
        assert_eq!(count_req("/account"), 1);
        assert_eq!(count_req("/tokeninfo"), 1);

        let s3 = client.get_account_summary("api-key-a", true).await.unwrap();
        assert_eq!(s3["fractal_level"], 52); // bypassed cache and updated it
        assert_eq!(s3["api_key_name"], "key-v2");
        assert_eq!(count_req("/account"), 2);
        assert_eq!(count_req("/tokeninfo"), 2);

        version.store(3, Ordering::SeqCst);
        let s4 = client.get_account_summary("api-key-a", false).await.unwrap();
        assert_eq!(s4["fractal_level"], 52); // cached value was updated by force_refresh
        assert_eq!(count_req("/account"), 2);

        // 2. Wallet: miss -> hit -> force_refresh
        let w1 = client.get_wallet("api-key-a", &["coin"], false).await.unwrap();
        assert_eq!(w1[0]["amount"], 300_000);
        let w2 = client.get_wallet("api-key-a", &["coin"], false).await.unwrap();
        assert_eq!(w2[0]["amount"], 300_000);
        assert_eq!(count_req("/account/wallet"), 1);
        version.store(4, Ordering::SeqCst);
        let w3 = client.get_wallet("api-key-a", &["coin"], true).await.unwrap();
        assert_eq!(w3[0]["amount"], 400_000);
        assert_eq!(count_req("/account/wallet"), 2);

        // 3. Cross-tool cache sharing & force_refresh on search_owned_items / list_characters
        let no_locations: &[&str] = &[];
        let owned = client
            .search_owned_items("api-key-a", &["19721"], true, no_locations, false)
            .await
            .unwrap();
        assert_eq!(owned[0].matches[0].total_count, 445); // bank(40) + mats(400) + char(5)
        assert_eq!(count_req("/characters?ids=all"), 1);
        assert_eq!(count_req("/account/materials"), 1);

        // list_characters reuses cached /characters?ids=all; force_refresh re-fetches it
        let chars = client.list_characters("api-key-a", false).await.unwrap();
        assert_eq!(chars.len(), 1);
        assert_eq!(chars[0]["name"], "Gunnar Ironbrew");
        assert_eq!(count_req("/characters?ids=all"), 1);
        let _ = client.list_characters("api-key-a", true).await.unwrap();
        assert_eq!(count_req("/characters?ids=all"), 2);

        // search_owned_items with force_refresh re-fetches bank/materials/inventory/characters
        version.store(5, Ordering::SeqCst);
        let owned_refreshed = client
            .search_owned_items("api-key-a", &["19721"], true, no_locations, true)
            .await
            .unwrap();
        assert_eq!(owned_refreshed[0].matches[0].total_count, 555); // bank(50) + mats(500) + char(5)
        assert_eq!(count_req("/account/bank"), 2);
        assert_eq!(count_req("/account/materials"), 2);
        assert_eq!(count_req("/account/inventory"), 2);
        assert_eq!(count_req("/characters?ids=all"), 3);

        // 4. Multi-word character inventory & details: cache sharing + single /tokeninfo on force_refresh
        let inv1 = client
            .get_character_inventory(
                "api-key-a",
                "Gunnar Ironbrew",
                false,
                None,
                None,
                false,
            )
            .await
            .unwrap();
        assert_eq!(inv1["bags"][0]["items"][0]["count"], 25);
        assert_eq!(count_req("/account/materials"), 2); // reused from search_owned_items
        assert_eq!(count_req("/characters/Gunnar%20Ironbrew/inventory"), 1);

        let inv2 = client
            .get_character_inventory(
                "api-key-a",
                "Gunnar Ironbrew",
                false,
                None,
                None,
                false,
            )
            .await
            .unwrap();
        assert_eq!(inv2["bags"][0]["items"][0]["count"], 25);
        assert_eq!(count_req("/characters/Gunnar%20Ironbrew/inventory"), 1);

        let token_before = count_req("/tokeninfo");
        version.store(6, Ordering::SeqCst);
        let inv3 = client
            .get_character_inventory(
                "api-key-a",
                "Gunnar Ironbrew",
                false,
                None,
                None,
                true,
            )
            .await
            .unwrap();
        assert_eq!(inv3["bags"][0]["items"][0]["count"], 30);
        assert_eq!(count_req("/tokeninfo"), token_before + 1);
        assert_eq!(count_req("/account/materials"), 3);
        assert_eq!(count_req("/characters/Gunnar%20Ironbrew/inventory"), 2);

        let d1 = client
            .get_character_details("api-key-a", "Gunnar Ironbrew", false, false)
            .await
            .unwrap();
        assert_eq!(d1["deaths"], 6);
        let d2 = client
            .get_character_details("api-key-a", "Gunnar Ironbrew", false, false)
            .await
            .unwrap();
        assert_eq!(d2["deaths"], 6);
        assert_eq!(count_req("/characters/Gunnar%20Ironbrew"), 1);
        version.store(7, Ordering::SeqCst);
        let d3 = client
            .get_character_details("api-key-a", "Gunnar Ironbrew", false, true)
            .await
            .unwrap();
        assert_eq!(d3["deaths"], 7);
        assert_eq!(count_req("/characters/Gunnar%20Ironbrew"), 2);

        // 5. Wizard's Vault: cache hit + force_refresh on all 3 tracks
        let v1 = client
            .get_wizards_vault("api-key-a", false, None, false, false)
            .await
            .unwrap();
        assert_eq!(v1["daily"]["meta_progress_current"], 7);
        let _ = client
            .get_wizards_vault("api-key-a", false, None, false, false)
            .await
            .unwrap();
        assert_eq!(count_req("/account/wizardsvault/daily"), 1);
        assert_eq!(count_req("/account/wizardsvault/weekly"), 1);
        assert_eq!(count_req("/account/wizardsvault/special"), 1);
        version.store(8, Ordering::SeqCst);
        let v2 = client
            .get_wizards_vault("api-key-a", false, None, false, true)
            .await
            .unwrap();
        assert_eq!(v2["daily"]["meta_progress_current"], 8);
        assert_eq!(count_req("/account/wizardsvault/daily"), 2);
        assert_eq!(count_req("/account/wizardsvault/weekly"), 2);
        assert_eq!(count_req("/account/wizardsvault/special"), 2);

        // 6. Trading Post activity: cache hit + force_refresh on buys, sells, and delivery
        let tp1 = client
            .get_trading_post_activity("api-key-a", false, None, None, false)
            .await
            .unwrap();
        assert_eq!(tp1["delivery_box"]["coins_copper"], 40_000);
        version.store(9, Ordering::SeqCst);
        let tp2 = client
            .get_trading_post_activity("api-key-a", false, None, None, false)
            .await
            .unwrap();
        assert_eq!(tp2["delivery_box"]["coins_copper"], 40_000);
        assert_eq!(count_req("/commerce/transactions/current/buys"), 1);
        assert_eq!(count_req("/commerce/transactions/current/sells"), 1);
        assert_eq!(count_req("/commerce/delivery"), 1);
        let tp3 = client
            .get_trading_post_activity("api-key-a", false, None, None, true)
            .await
            .unwrap();
        assert_eq!(tp3["delivery_box"]["coins_copper"], 45_000);
        assert_eq!(count_req("/commerce/transactions/current/buys"), 2);
        assert_eq!(count_req("/commerce/transactions/current/sells"), 2);
        assert_eq!(count_req("/commerce/delivery"), 2);

        // 7. Unlocks: mounts, dyes (id-list + static defs), and skins — cache hit + force_refresh
        let _ = client.check_unlocks("api-key-a", "mounts", None, false).await.unwrap();
        let _ = client.check_unlocks("api-key-a", "mounts", None, false).await.unwrap();
        assert_eq!(count_req("/account/mounts/types"), 1);
        let _ = client.check_unlocks("api-key-a", "mounts", None, true).await.unwrap();
        assert_eq!(count_req("/account/mounts/types"), 2);

        version.store(5, Ordering::SeqCst);
        let dyes1 = client
            .check_unlocks("api-key-a", "dyes", Some("abyss"), false)
            .await
            .unwrap();
        assert_eq!(dyes1["total_unlocked"], 1);
        version.store(6, Ordering::SeqCst);
        let dyes2 = client
            .check_unlocks("api-key-a", "dyes", Some("abyss"), false)
            .await
            .unwrap();
        assert_eq!(dyes2["total_unlocked"], 1);
        assert_eq!(count_req("/account/dyes"), 1);
        let dyes3 = client
            .check_unlocks("api-key-a", "dyes", Some("abyss"), true)
            .await
            .unwrap();
        assert_eq!(dyes3["total_unlocked"], 2);
        assert_eq!(count_req("/account/dyes"), 2);

        version.store(5, Ordering::SeqCst);
        let skins1 = client.check_unlocks("api-key-a", "skins", None, false).await.unwrap();
        assert_eq!(skins1["total_unlocked"], 2);
        version.store(6, Ordering::SeqCst);
        let skins2 = client.check_unlocks("api-key-a", "skins", None, false).await.unwrap();
        assert_eq!(skins2["total_unlocked"], 2);
        assert_eq!(count_req("/account/skins"), 1);
        let skins3 = client.check_unlocks("api-key-a", "skins", None, true).await.unwrap();
        assert_eq!(skins3["total_unlocked"], 3);
        assert_eq!(count_req("/account/skins"), 2);

        // 8. Achievements: cache hit + force_refresh
        let a1 = client.search_achievements("api-key-a", &["100"], true, false).await.unwrap();
        assert_eq!(a1[0].matches[0]["current"], 6);
        version.store(7, Ordering::SeqCst);
        let a2 = client.search_achievements("api-key-a", &["100"], true, false).await.unwrap();
        assert_eq!(a2[0].matches[0]["current"], 6);
        assert_eq!(count_req("/account/achievements"), 1);
        let a3 = client.search_achievements("api-key-a", &["100"], true, true).await.unwrap();
        assert_eq!(a3[0].matches[0]["current"], 7);
        assert_eq!(count_req("/account/achievements"), 2);
    }

    #[tokio::test]
    async fn test_account_cache_isolates_api_keys_respects_ttl_and_skips_errors() {
        let req_count = Arc::new(AtomicUsize::new(0));
        let fail_wallet = Arc::new(std::sync::atomic::AtomicBool::new(true));

        let count_clone = req_count.clone();
        let fail_clone = fail_wallet.clone();
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::with_mock_responder(cache.clone(), move |path| match path {
            "/tokeninfo" => Ok(serde_json::json!({
                "id": "tok",
                "name": "test",
                "permissions": ["wallet"]
            })),
            "/currencies?ids=all" => Ok(serde_json::json!([
                {"id": 1, "name": "Coin", "description": ""}
            ])),
            "/account/wallet" => {
                let n = count_clone.fetch_add(1, Ordering::SeqCst) + 1;
                if fail_clone.load(Ordering::SeqCst) {
                    return Err(CoreError::ApiError {
                        status: 503,
                        message: "temporary outage".into(),
                    });
                }
                Ok(serde_json::json!([{"id": 1, "value": (n as u64) * 10_000}]))
            }
            other => Err(CoreError::ApiError {
                status: 404,
                message: format!("unexpected path: {other}"),
            }),
        })
        .unwrap();

        // 1. Transient errors are not cached
        let err = client.get_wallet("key-alice", &["coin"], false).await;
        assert!(err.is_err());
        fail_wallet.store(false, Ordering::SeqCst);

        // 2. Alice fetches fresh value (n=2 -> 20_000) and gets cached on repeat (including untrimmed whitespace parity)
        let alice1 = client.get_wallet("key-alice", &["coin"], false).await.unwrap();
        assert_eq!(alice1[0]["amount"], 20_000);
        let alice2 = client.get_wallet("  key-alice\n", &["coin"], false).await.unwrap();
        assert_eq!(alice2[0]["amount"], 20_000);
        assert_eq!(req_count.load(Ordering::SeqCst), 2);

        // 3. Bob has an isolated cache key (fetches n=3 -> 30_000; does not read Alice's entry)
        let bob1 = client.get_wallet("key-bob", &["coin"], false).await.unwrap();
        assert_eq!(bob1[0]["amount"], 30_000);
        assert_eq!(req_count.load(Ordering::SeqCst), 3);

        // SHA-256 fingerprint is 64 lowercase hex chars, ignores surrounding whitespace, and never embeds raw key
        let fp = short_key_fingerprint("key-alice");
        assert_eq!(fp.len(), 64);
        assert!(fp.chars().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));
        assert_eq!(fp, short_key_fingerprint("  key-alice\n"));
        assert_ne!(fp, short_key_fingerprint("key-bob"));

        let alice_cache_key = account_cache_key("key-alice", "/account/wallet");
        assert!(!alice_cache_key.contains("key-alice"));
        assert!(alice_cache_key.ends_with(":/account/wallet"));

        // 4. Expired entry (ttl_secs = -1) triggers a fresh fetch (n=4 -> 40_000)
        cache
            .set_json(
                ACCOUNT_CACHE_NAMESPACE,
                &alice_cache_key,
                &vec![WalletEntry { id: 1, value: 999 }],
                -1,
            )
            .await
            .unwrap();
        let alice3 = client.get_wallet("key-alice", &["coin"], false).await.unwrap();
        assert_eq!(alice3[0]["amount"], 40_000);
        assert_eq!(req_count.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn test_account_cache_degrades_gracefully_on_sqlite_read_and_write_errors() {
        // Uninitialized SQLite pool (no kv_cache table) causes both read and write cache errors.
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        let broken_cache = CacheStore::from_pool(pool);
        let client = Gw2Client::with_mock_responder(broken_cache, |path| match path {
            "/tokeninfo" => Ok(serde_json::json!({
                "id": "tok-1",
                "name": "test",
                "permissions": ["account"]
            })),
            "/account" => Ok(serde_json::json!({
                "id": "acct-1",
                "name": "Commander.1234",
                "age": 3600,
                "fractal_level": 100
            })),
            other => Err(CoreError::ApiError {
                status: 404,
                message: format!("unexpected path: {other}"),
            }),
        })
        .unwrap();

        let summary = client.get_account_summary("api-key-a", false).await.unwrap();
        assert_eq!(summary["account_name"], "Commander.1234");
        assert_eq!(summary["fractal_level"], 100);
    }

    #[tokio::test]
    async fn test_revoked_permission_rejected_even_with_warm_account_cache() {
        let has_wallet_scope = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let scope_clone = has_wallet_scope.clone();
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::with_mock_responder(cache.clone(), move |path| match path {
            "/tokeninfo" => {
                let perms = if scope_clone.load(Ordering::SeqCst) {
                    vec!["account", "wallet"]
                } else {
                    vec!["account"]
                };
                Ok(serde_json::json!({
                    "id": "tok-1",
                    "name": "test",
                    "permissions": perms
                }))
            }
            "/currencies?ids=all" => Ok(serde_json::json!([
                {"id": 1, "name": "Coin", "description": ""}
            ])),
            "/account/wallet" => Ok(serde_json::json!([{"id": 1, "value": 50_000}])),
            other => Err(CoreError::ApiError {
                status: 404,
                message: format!("unexpected path: {other}"),
            }),
        })
        .unwrap();

        // Warm both /tokeninfo and /account/wallet caches
        let w = client.get_wallet("api-key-a", &["coin"], false).await.unwrap();
        assert_eq!(w[0]["amount"], 50_000);

        // Revoke wallet scope on ArenaNet
        has_wallet_scope.store(false, Ordering::SeqCst);

        // 1. force_refresh rejects before reading warm /account/wallet cache
        let err = client
            .get_wallet("api-key-a", &["coin"], true)
            .await
            .unwrap_err();
        assert!(matches!(err, CoreError::MissingPermission(ref s) if s == "wallet"));

        // 2. Once /tokeninfo expires (120s), normal call also rejects despite warm /account/wallet cache
        let key_tag = short_key_fingerprint("api-key-a");
        cache
            .set_json(
                "tokeninfo",
                &key_tag,
                &TokenInfo {
                    id: "tok-1".into(),
                    name: "test".into(),
                    permissions: vec!["account".into(), "wallet".into()],
                },
                -1,
            )
            .await
            .unwrap();
        let err2 = client
            .get_wallet("api-key-a", &["coin"], false)
            .await
            .unwrap_err();
        assert!(matches!(err2, CoreError::MissingPermission(ref s) if s == "wallet"));
    }

    #[tokio::test]
    async fn test_wizards_vault_season_and_shop_listings() {
        let req_counts: Arc<std::sync::Mutex<HashMap<String, usize>>> =
            Arc::new(std::sync::Mutex::new(HashMap::new()));
        let counts_clone = req_counts.clone();
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();

        let client = Gw2Client::with_mock_responder(cache, move |path| {
            *counts_clone
                .lock()
                .unwrap()
                .entry(path.to_string())
                .or_insert(0) += 1;
            match path {
                "/tokeninfo" => Ok(serde_json::json!({
                    "id": "tok-wv",
                    "name": "wv-test",
                    "permissions": ["account", "progression"]
                })),
                "/wizardsvault" => Ok(serde_json::json!({
                    "title": "Winter of Monuments Season",
                    "start": "2024-12-31T17:00:00Z",
                    "end": "2027-04-13T16:00:00Z"
                })),
                "/account/wizardsvault/daily"
                | "/account/wizardsvault/weekly"
                | "/account/wizardsvault/special" => Ok(serde_json::json!({
                    "meta_progress_current": 1,
                    "meta_progress_complete": 4,
                    "meta_reward_astral": 20,
                    "meta_reward_claimed": false,
                    "objectives": []
                })),
                "/account/wizardsvault/listings" => Ok(serde_json::json!([
                    {
                        "id": 20,
                        "item_id": 19976,
                        "item_count": 1,
                        "type": "Normal",
                        "cost": 9,
                        "purchased": 60,
                        "purchase_limit": 60
                    },
                    {
                        "id": 10,
                        "item_id": 100400,
                        "item_count": 1,
                        "type": "Featured",
                        "cost": 1000,
                        "purchased": 0,
                        "purchase_limit": 1
                    },
                    {
                        "id": 30,
                        "item_id": 100401,
                        "item_count": 1,
                        "type": "Normal",
                        "cost": 30
                    },
                    {
                        "id": 5,
                        "item_id": 100402,
                        "item_count": 1,
                        "type": "Legacy",
                        "cost": 450,
                        "purchased": 0,
                        "purchase_limit": 1
                    }
                ])),
                p if p.starts_with("/items?ids=") => {
                    let ids_str = p.trim_start_matches("/items?ids=");
                    let mut out = Vec::new();
                    for raw_id in ids_str.split(',') {
                        let id: u64 = raw_id.parse().unwrap();
                        let name = match id {
                            19976 => "Mystic Coin",
                            100400 => "Legendary Weapon Starter Kit",
                            100401 => "Bag of Coins",
                            100402 => "Legacy Cape Skin",
                            _ => "Unknown",
                        };
                        out.push(serde_json::json!({
                            "id": id,
                            "name": name,
                            "type": "Consumable",
                            "rarity": "Exotic",
                            "level": 0,
                            "vendor_value": 0
                        }));
                    }
                    Ok(serde_json::Value::Array(out))
                }
                other => Err(CoreError::ApiError {
                    status: 404,
                    message: format!("unexpected path: {other}"),
                }),
            }
        })
        .unwrap();

        let count = |path: &str| -> usize {
            *req_counts.lock().unwrap().get(path).unwrap_or(&0)
        };

        // 1. Default call includes season info and does NOT fetch shop listings
        let base = client
            .get_wizards_vault("api-key-wv", false, None, false, false)
            .await
            .unwrap();
        assert_eq!(base["season"]["title"], "Winter of Monuments Season");
        assert!(base.get("listings").is_none());
        assert_eq!(count("/account/wizardsvault/listings"), 0);

        // 2. Listing type filter auto-enables listings and only resolves filtered item IDs
        let featured = client
            .get_wizards_vault("api-key-wv", false, Some("featured"), false, false)
            .await
            .unwrap();
        assert_eq!(featured["listings_summary"]["listing_type_filter"], "Featured");
        assert_eq!(featured["listings_summary"]["total_in_scope"], 1);
        assert_eq!(featured["listings"].as_array().unwrap().len(), 1);
        assert_eq!(
            featured["listings"][0]["item_name"],
            "Legendary Weapon Starter Kit"
        );
        assert_eq!(featured["listings"][0]["remaining"], 1);
        assert_eq!(featured["listings"][0]["sold_out"], false);

        // 3. only_available omits sold-out items and keeps unlimited items (purchase_limit/purchased/remaining = null)
        let avail = client
            .get_wizards_vault("api-key-wv", false, None, true, false)
            .await
            .unwrap();
        assert_eq!(avail["listings_summary"]["total_in_scope"], 4);
        assert_eq!(avail["listings_summary"]["available_count"], 3);
        assert_eq!(avail["listings_summary"]["sold_out_count"], 1);
        assert_eq!(avail["listings_summary"]["returned_count"], 3);
        let returned = avail["listings"].as_array().unwrap();
        // Sorted Featured -> Normal -> Legacy
        assert_eq!(returned[0]["type"], "Featured");
        assert_eq!(returned[0]["purchased"], 0);
        assert_eq!(returned[1]["type"], "Normal");
        assert_eq!(returned[1]["item_name"], "Bag of Coins");
        assert!(returned[1]["purchased"].is_null());
        assert!(returned[1]["purchase_limit"].is_null());
        assert!(returned[1]["remaining"].is_null());
        assert_eq!(returned[1]["sold_out"], false);
        assert_eq!(returned[2]["type"], "Legacy");
        // Cached listings reused; static season fetched once
        assert_eq!(count("/account/wizardsvault/listings"), 1);
        assert_eq!(count("/wizardsvault"), 1);

        // 4. force_refresh bypasses cached listings but keeps static season cached
        let _ = client
            .get_wizards_vault("api-key-wv", true, None, false, true)
            .await
            .unwrap();
        assert_eq!(count("/account/wizardsvault/listings"), 2);
        assert_eq!(count("/wizardsvault"), 1);

        // 5. Invalid listing_type fails cleanly
        let err = client
            .get_wizards_vault("api-key-wv", true, Some("bogus"), false, false)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Unsupported listing_type"));
    }

    #[tokio::test]
    async fn test_daily_fractals_public_and_authenticated() {
        let req_counts: Arc<std::sync::Mutex<HashMap<String, usize>>> =
            Arc::new(std::sync::Mutex::new(HashMap::new()));
        let counts_clone = req_counts.clone();
        let allow_progression = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let prog_clone = allow_progression.clone();

        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::with_mock_responder(cache, move |path| {
            *counts_clone
                .lock()
                .unwrap()
                .entry(path.to_string())
                .or_insert(0) += 1;
            match path {
                "/achievements/categories/88" => Ok(serde_json::json!({
                    "id": 88,
                    "name": "Daily Fractals",
                    "description": "",
                    "achievements": [3038, 3063, 2977, 2363, 2560]
                })),
                p if p.starts_with("/achievements?ids=") => Ok(serde_json::json!([
                    {
                        "id": 3038,
                        "name": "Daily Tier 4 Chaos",
                        "requirement": "Complete Chaos at fractal scale 76 or higher."
                    },
                    {
                        "id": 3063,
                        "name": "Daily Tier 1 Chaos",
                        "requirement": "Complete Chaos at fractal scale 1 or higher."
                    },
                    {
                        "id": 2977,
                        "name": "Daily Tier 1 Cliffside",
                        "requirement": "Complete Cliffside at Fractal scale 1 or higher."
                    },
                    {
                        "id": 2363,
                        "name": "Daily Recommended Fractal\u{2014}Scale 32",
                        "requirement": "Complete scale 32."
                    },
                    {
                        "id": 2560,
                        "name": "Daily Recommended Fractal - Scale 10",
                        "requirement": "Complete scale 10."
                    }
                ])),
                "/tokeninfo" => {
                    let perms = if prog_clone.load(Ordering::SeqCst) {
                        vec!["account", "progression"]
                    } else {
                        vec!["account"]
                    };
                    Ok(serde_json::json!({
                        "id": "tok-frac",
                        "name": "frac-test",
                        "permissions": perms
                    }))
                }
                "/account/achievements" => Ok(serde_json::json!([
                    {"id": 3063, "done": true},
                    {"id": 2560, "done": true},
                    {"id": 3038, "done": false}
                ])),
                "/account" => Ok(serde_json::json!({
                    "id": "acct-1",
                    "name": "FractalRunner.1234",
                    "fractal_level": 100
                })),
                other => Err(CoreError::ApiError {
                    status: 404,
                    message: format!("unexpected path: {other}"),
                }),
            }
        })
        .unwrap();

        // 1. Public call without API key
        let pub_res = client.get_daily_fractals(None, false).await.unwrap();
        assert_eq!(pub_res["category_id"], 88);
        assert_eq!(pub_res["account_progress_included"], false);
        assert!(pub_res["account_fractal_level"].is_null());
        let dailies = pub_res["daily_fractals"].as_array().unwrap();
        assert_eq!(dailies.len(), 2);
        assert_eq!(dailies[0]["fractal"], "Chaos");
        assert_eq!(dailies[0]["tiers"][0]["tier"], 1);
        assert_eq!(dailies[0]["tiers"][1]["tier"], 4);
        assert!(dailies[0]["tiers"][0].get("completed").is_none());
        assert_eq!(dailies[1]["fractal"], "Cliffside");
        let recs = pub_res["recommended_fractals"].as_array().unwrap();
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[0]["scale"], 10);
        assert_eq!(recs[1]["scale"], 32);

        // 2. Authenticated call annotates completion + fractal level
        let auth_res = client
            .get_daily_fractals(Some("api-key-frac"), false)
            .await
            .unwrap();
        assert_eq!(auth_res["account_progress_included"], true);
        assert_eq!(auth_res["account_fractal_level"], 100);
        assert_eq!(auth_res["daily_fractals"][0]["tiers"][0]["completed"], true);
        assert_eq!(auth_res["daily_fractals"][0]["tiers"][1]["completed"], false);
        assert_eq!(auth_res["recommended_fractals"][0]["completed"], true);
        assert_eq!(auth_res["recommended_fractals"][1]["completed"], false);
        assert_eq!(
            *req_counts
                .lock()
                .unwrap()
                .get("/achievements/categories/88")
                .unwrap_or(&0),
            1
        );

        // 3. force_refresh refreshes caller's account progress without bypassing shared public category 88 cache
        let _ = client
            .get_daily_fractals(Some("api-key-frac"), true)
            .await
            .unwrap();
        assert_eq!(
            *req_counts
                .lock()
                .unwrap()
                .get("/account/achievements")
                .unwrap_or(&0),
            2
        );
        assert_eq!(
            *req_counts
                .lock()
                .unwrap()
                .get("/achievements/categories/88")
                .unwrap_or(&0),
            1
        );

        // 4. Key missing 'progression' degrades gracefully to public rotation
        allow_progression.store(false, Ordering::SeqCst);
        let degraded = client
            .get_daily_fractals(Some("api-key-no-prog"), true)
            .await
            .unwrap();
        assert_eq!(degraded["account_progress_included"], false);
        assert!(
            degraded["account_progress_note"]
                .as_str()
                .unwrap()
                .contains("progression")
        );
        assert_eq!(
            *req_counts
                .lock()
                .unwrap()
                .get("/achievements/categories/88")
                .unwrap_or(&0),
            1
        );
    }

    #[tokio::test]
    async fn test_daily_weekly_progress_all_and_filtered() {
        let req_counts: Arc<std::sync::Mutex<HashMap<String, usize>>> =
            Arc::new(std::sync::Mutex::new(HashMap::new()));
        let counts_clone = req_counts.clone();
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();

        let client = Gw2Client::with_mock_responder(cache, move |path| {
            *counts_clone
                .lock()
                .unwrap()
                .entry(path.to_string())
                .or_insert(0) += 1;
            match path {
                "/tokeninfo" => Ok(serde_json::json!({
                    "id": "tok-dw",
                    "name": "dw-test",
                    "permissions": ["account", "progression"]
                })),
                "/worldbosses" => Ok(serde_json::json!(["megadestroyer", "tequatl_the_sunless"])),
                "/account/worldbosses" => Ok(serde_json::json!(["tequatl_the_sunless"])),
                "/mapchests" => Ok(serde_json::json!([
                    "auric_basin_heros_choice_chest",
                    "verdant_brink_heros_choice_chest"
                ])),
                "/account/mapchests" => {
                    Ok(serde_json::json!(["auric_basin_heros_choice_chest"]))
                }
                "/dailycrafting" => Ok(serde_json::json!([
                    "charged_quartz_crystal",
                    "lump_of_mithrilium"
                ])),
                "/account/dailycrafting" => Ok(serde_json::json!([])),
                "/dungeons?ids=all" => Ok(serde_json::json!([
                    {
                        "id": "ascalonian_catacombs",
                        "paths": [
                            {"id": "ac_story", "type": "Story"},
                            {"id": "hodgins", "type": "Explorable"}
                        ]
                    }
                ])),
                "/account/dungeons" => Ok(serde_json::json!(["hodgins"])),
                "/raids?ids=all" => Ok(serde_json::json!([
                    {
                        "id": "forsaken_thicket",
                        "wings": [
                            {
                                "id": "spirit_vale",
                                "events": [
                                    {"id": "vale_guardian", "type": "Boss"},
                                    {"id": "gorseval", "type": "Boss"}
                                ]
                            }
                        ]
                    }
                ])),
                "/account/raids" => Ok(serde_json::json!(["vale_guardian"])),
                other => Err(CoreError::ApiError {
                    status: 404,
                    message: format!("unexpected path: {other}"),
                }),
            }
        })
        .unwrap();

        let count = |path: &str| -> usize {
            *req_counts.lock().unwrap().get(path).unwrap_or(&0)
        };

        // 1. Filtered subset only fetches requested categories
        let sub = client
            .get_daily_weekly_progress("api-key-dw", &["world_bosses", "map-chests"], false)
            .await
            .unwrap();
        assert_eq!(sub["world_bosses"]["completed_count"], 1);
        assert_eq!(sub["world_bosses"]["remaining"], serde_json::json!(["megadestroyer"]));
        assert_eq!(sub["map_chests"]["completed_count"], 1);
        assert!(sub.get("dungeons").is_none());
        assert!(sub.get("raids").is_none());
        assert_eq!(count("/account/raids"), 0);
        assert_eq!(count("/account/dungeons"), 0);

        // 2. Empty categories fetches all 5
        let all = client
            .get_daily_weekly_progress::<&str>("api-key-dw", &[], false)
            .await
            .unwrap();
        assert_eq!(all["daily_crafting"]["total_count"], 2);
        assert_eq!(all["daily_crafting"]["completed_count"], 0);
        assert_eq!(all["dungeons"]["completed_paths_count"], 1);
        assert_eq!(all["dungeons"]["total_paths_count"], 2);
        assert_eq!(all["raids"]["completed_encounters_count"], 1);
        assert_eq!(all["raids"]["total_encounters_count"], 2);
        assert_eq!(
            all["raids"]["raids"][0]["wings"][0]["remaining_encounters"][0]["id"],
            "gorseval"
        );
        // World bosses and map chests were served from cache
        assert_eq!(count("/account/worldbosses"), 1);
        assert_eq!(count("/account/mapchests"), 1);

        // 3. Invalid category fails cleanly
        let err = client
            .get_daily_weekly_progress("api-key-dw", &["strikes"], false)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Unsupported category"));
    }

    #[tokio::test]
    async fn test_masteries_zero_indexed_levels_and_filters() {
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::with_mock_responder(cache, |path| match path {
            "/tokeninfo" => Ok(serde_json::json!({
                "id": "tok-m",
                "name": "mastery-test",
                "permissions": ["account", "progression"]
            })),
            "/masteries?ids=all" => Ok(serde_json::json!([
                {
                    "id": 1,
                    "name": "Gliding",
                    "order": 1,
                    "region": "Maguuma",
                    "levels": [
                        {"name": "Glider Basics"},
                        {"name": "Updraft Use"},
                        {"name": "Ley Line Gliding"}
                    ]
                },
                {
                    "id": 2,
                    "name": "Fractal Attunement",
                    "order": 1,
                    "region": "Tyria",
                    "levels": [
                        {"name": "Follows Advice"},
                        {"name": "Agony Channeler"}
                    ]
                },
                {
                    "id": 3,
                    "name": "Jade Bots",
                    "order": 1,
                    "region": "Jade",
                    "levels": [
                        {"name": "Jade Bot"},
                        {"name": "Rescue Protocol"}
                    ]
                }
            ])),
            // 0-indexed: id=1 level=2 => 3/3 maxed; id=2 level=0 => 1/2 in progress; id=3 absent => 0/2 locked
            "/account/masteries" => Ok(serde_json::json!([
                {"id": 1, "level": 2},
                {"id": 2, "level": 0}
            ])),
            "/account/mastery/points" => Ok(serde_json::json!({
                "totals": [
                    {"region": "Maguuma", "spent": 20, "earned": 25},
                    {"region": "Tyria", "spent": 5, "earned": 12}
                ],
                "unlocked": [1, 2]
            })),
            other => Err(CoreError::ApiError {
                status: 404,
                message: format!("unexpected path: {other}"),
            }),
        })
        .unwrap();

        // 1. Full overview verifies 0-indexed conversion
        let all = client
            .get_masteries("api-key-m", None, None, false)
            .await
            .unwrap();
        assert_eq!(all["summary"]["total_tracks_matched"], 3);
        assert_eq!(all["summary"]["completed_tracks"], 1);
        assert_eq!(all["summary"]["in_progress_tracks"], 1);
        assert_eq!(all["summary"]["locked_tracks"], 1);
        assert_eq!(all["summary"]["total_levels_unlocked"], 4);
        assert_eq!(all["summary"]["total_levels_possible"], 7);

        let tracks = all["tracks"].as_array().unwrap();
        let gliding = tracks.iter().find(|t| t["name"] == "Gliding").unwrap();
        assert_eq!(gliding["unlocked_levels"], 3);
        assert_eq!(gliding["completed"], true);
        assert_eq!(gliding["highest_unlocked_tier"], "Ley Line Gliding");
        assert!(gliding["next_locked_tier"].is_null());

        let frac = tracks
            .iter()
            .find(|t| t["name"] == "Fractal Attunement")
            .unwrap();
        assert_eq!(frac["unlocked_levels"], 1);
        assert_eq!(frac["completed"], false);
        assert_eq!(frac["highest_unlocked_tier"], "Follows Advice");
        assert_eq!(frac["next_locked_tier"], "Agony Channeler");

        let jade = tracks.iter().find(|t| t["name"] == "Jade Bots").unwrap();
        assert_eq!(jade["unlocked_levels"], 0);
        assert_eq!(jade["completed"], false);
        assert!(jade["highest_unlocked_tier"].is_null());
        assert_eq!(jade["next_locked_tier"], "Jade Bot");

        // 2. Expansion alias filter ("Heart of Thorns" matches "Maguuma")
        let hot = client
            .get_masteries("api-key-m", Some("Heart of Thorns"), None, false)
            .await
            .unwrap();
        assert_eq!(hot["tracks"].as_array().unwrap().len(), 1);
        assert_eq!(hot["tracks"][0]["name"], "Gliding");
        assert_eq!(hot["mastery_points"][0]["available"], 5);

        // 3. Query filter matches individual tier name ("Follows Advice")
        let tier_match = client
            .get_masteries("api-key-m", None, Some("follows advice"), false)
            .await
            .unwrap();
        assert_eq!(tier_match["tracks"].as_array().unwrap().len(), 1);
        assert_eq!(tier_match["tracks"][0]["name"], "Fractal Attunement");

        // 4. Expansion abbreviations ("hot", "eod") and combined region + query filters work
        let hot_abbr = client
            .get_masteries("api-key-m", Some("hot"), Some("gliding"), false)
            .await
            .unwrap();
        assert_eq!(hot_abbr["tracks"].as_array().unwrap().len(), 1);
        assert_eq!(hot_abbr["tracks"][0]["name"], "Gliding");

        let eod_abbr = client
            .get_masteries("api-key-m", Some("eod"), None, false)
            .await
            .unwrap();
        assert_eq!(eod_abbr["tracks"].as_array().unwrap().len(), 1);
        assert_eq!(eod_abbr["tracks"][0]["name"], "Jade Bots");
    }

    #[test]
    fn test_secs_until_next_utc_midnight() {
        let near_midnight = chrono::DateTime::parse_from_rfc3339("2026-12-13T23:59:30Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(secs_until_next_utc_midnight(near_midnight), 30);

        let exact_midnight = chrono::DateTime::parse_from_rfc3339("2026-12-13T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(secs_until_next_utc_midnight(exact_midnight), 86_400);
    }

    #[tokio::test]
    async fn test_wizards_vault_partial_and_total_upstream_failures() {
        let fail_all = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fail_all_clone = fail_all.clone();
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();

        let client = Gw2Client::with_mock_responder(cache, move |path| match path {
            "/tokeninfo" => Ok(serde_json::json!({
                "id": "tok-wv-err",
                "name": "wv-err",
                "permissions": ["account", "progression"]
            })),
            "/wizardsvault" => Err(CoreError::ApiError {
                status: 503,
                message: "season outage".into(),
            }),
            "/account/wizardsvault/daily" => {
                if fail_all_clone.load(Ordering::SeqCst) {
                    Err(CoreError::ApiError {
                        status: 503,
                        message: "daily outage".into(),
                    })
                } else {
                    Ok(serde_json::json!({
                        "meta_progress_current": 2,
                        "meta_progress_complete": 4,
                        "meta_reward_astral": 20,
                        "meta_reward_claimed": false,
                        "objectives": []
                    }))
                }
            }
            "/account/wizardsvault/weekly"
            | "/account/wizardsvault/special"
            | "/account/wizardsvault/listings" => Err(CoreError::ApiError {
                status: 503,
                message: "track outage".into(),
            }),
            other => Err(CoreError::ApiError {
                status: 404,
                message: format!("unexpected path: {other}"),
            }),
        })
        .unwrap();

        // 1. Partial failure returns Ok with explicit `errors` map
        let partial = client
            .get_wizards_vault("api-key-err", true, None, false, false)
            .await
            .unwrap();
        assert!(partial["daily"].is_object());
        assert!(partial["weekly"].is_null());
        assert!(partial["listings"].is_null());
        let errs = partial["errors"].as_object().unwrap();
        assert!(errs.contains_key("season"));
        assert!(errs.contains_key("weekly"));
        assert!(errs.contains_key("special"));
        assert!(errs.contains_key("listings"));

        // 2. Total failure across all account endpoints returns Err instead of Ok(all nulls)
        fail_all.store(true, Ordering::SeqCst);
        let err = client
            .get_wizards_vault("api-key-err", true, None, false, true)
            .await
            .unwrap_err();
        assert!(matches!(err, CoreError::ApiError { status: 503, .. }));
    }

    #[tokio::test]
    async fn test_daily_fractals_edge_cases_and_dedup() {
        let account_calls = Arc::new(AtomicUsize::new(0));
        let acct_clone = account_calls.clone();
        let fail_achs = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fail_clone = fail_achs.clone();

        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::with_mock_responder(cache, move |path| match path {
            "/achievements/categories/88" => Ok(serde_json::json!({
                "id": 88,
                "name": "Daily Fractals",
                "description": "",
                // Duplicate 3063 + non-standard achievement 9999
                "achievements": [3063, 3063, 9999]
            })),
            p if p.starts_with("/achievements?ids=") => Ok(serde_json::json!([
                {
                    "id": 3063,
                    "name": "Daily Tier 1 Chaos",
                    "requirement": "Complete Chaos."
                },
                {
                    "id": 9999,
                    "name": "Bonus Fractal Event",
                    "requirement": "Special bonus."
                }
            ])),
            "/tokeninfo" => Ok(serde_json::json!({
                "id": "tok-prog-only",
                "name": "prog-only",
                "permissions": ["progression"]
            })),
            "/account/achievements" => {
                if fail_clone.load(Ordering::SeqCst) {
                    Err(CoreError::ApiError {
                        status: 503,
                        message: "ach outage".into(),
                    })
                } else {
                    Ok(serde_json::json!([{"id": 3063, "done": true}]))
                }
            }
            "/account" => {
                acct_clone.fetch_add(1, Ordering::SeqCst);
                Ok(serde_json::json!({"id": "a", "name": "n", "fractal_level": 50}))
            }
            other => Err(CoreError::ApiError {
                status: 404,
                message: format!("unexpected path: {other}"),
            }),
        })
        .unwrap();

        // 1. Key with `progression` but NOT `account` skips `/account`, deduplicates 3063, puts 9999 in other_achievements
        let res = client
            .get_daily_fractals(Some("api-key-prog-only"), false)
            .await
            .unwrap();
        assert_eq!(res["account_progress_included"], true);
        assert!(res["account_fractal_level"].is_null());
        assert_eq!(account_calls.load(Ordering::SeqCst), 0);
        assert_eq!(res["daily_fractals"][0]["tiers"].as_array().unwrap().len(), 1);
        assert_eq!(res["other_achievements"].as_array().unwrap().len(), 1);
        assert_eq!(res["other_achievements"][0]["achievement_id"], 9999);

        // 2. Whitespace-only API key treated as public call
        let ws = client.get_daily_fractals(Some("   "), false).await.unwrap();
        assert_eq!(ws["account_progress_included"], false);
        assert!(ws.get("account_progress_note").is_none());

        // 3. `/account/achievements` failure degrades with `account_progress_note`
        fail_achs.store(true, Ordering::SeqCst);
        let degraded = client
            .get_daily_fractals(Some("api-key-prog-only"), true)
            .await
            .unwrap();
        assert_eq!(degraded["account_progress_included"], false);
        assert!(
            degraded["account_progress_note"]
                .as_str()
                .unwrap()
                .contains("Could not load account completion status")
        );
    }

    #[tokio::test]
    async fn test_daily_weekly_progress_edge_cases_and_errors() {
        let req_counts: Arc<std::sync::Mutex<HashMap<String, usize>>> =
            Arc::new(std::sync::Mutex::new(HashMap::new()));
        let counts_clone = req_counts.clone();
        let fail_wb = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fail_wb_clone = fail_wb.clone();

        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::with_mock_responder(cache, move |path| {
            *counts_clone
                .lock()
                .unwrap()
                .entry(path.to_string())
                .or_insert(0) += 1;
            match path {
                "/tokeninfo" => Ok(serde_json::json!({
                    "id": "tok-dw-edge",
                    "name": "dw-edge",
                    "permissions": ["account", "progression"]
                })),
                "/worldbosses" => Ok(serde_json::json!(["megadestroyer"])),
                "/account/worldbosses" => {
                    if fail_wb_clone.load(Ordering::SeqCst) {
                        Err(CoreError::ApiError {
                            status: 503,
                            message: "wb outage".into(),
                        })
                    } else {
                        Ok(serde_json::json!(["megadestroyer", "new_unlisted_boss"]))
                    }
                }
                "/raids?ids=all" => Ok(serde_json::json!([
                    {
                        "id": "forsaken_thicket",
                        "wings": [
                            {
                                "id": "spirit_vale",
                                "events": [{"id": "vale_guardian", "type": "Boss"}]
                            }
                        ]
                    }
                ])),
                "/account/raids" => {
                    Ok(serde_json::json!(["vale_guardian", "future_wing_boss"]))
                }
                other => Err(CoreError::ApiError {
                    status: 404,
                    message: format!("unexpected path: {other}"),
                }),
            }
        })
        .unwrap();

        let count = |path: &str| -> usize {
            *req_counts.lock().unwrap().get(path).unwrap_or(&0)
        };

        // 1. Space-separated category works, unlisted completed boss/raid keep totals invariant
        let res = client
            .get_daily_weekly_progress("api-key-dw-e", &["world bosses", "raids"], false)
            .await
            .unwrap();
        assert_eq!(res["world_bosses"]["completed_count"], 2);
        assert_eq!(res["world_bosses"]["total_count"], 2);
        assert_eq!(res["raids"]["completed_encounters_count"], 2);
        assert_eq!(res["raids"]["total_encounters_count"], 2);
        assert_eq!(
            res["raids"]["unlisted_completed"],
            serde_json::json!(["future_wing_boss"])
        );

        // 2. force_refresh refreshes account endpoints while static catalogs stay cached
        let _ = client
            .get_daily_weekly_progress("api-key-dw-e", &["world bosses"], true)
            .await
            .unwrap();
        assert_eq!(count("/account/worldbosses"), 2);
        assert_eq!(count("/worldbosses"), 1);

        // 3. Partial failure reports `errors` map; total failure returns Err
        fail_wb.store(true, Ordering::SeqCst);
        let partial = client
            .get_daily_weekly_progress("api-key-dw-e", &["worldbosses", "raids"], true)
            .await
            .unwrap();
        assert!(partial["world_bosses"].is_null());
        assert!(partial["raids"].is_object());
        assert!(partial["errors"]["world_bosses"].is_string());

        let total_err = client
            .get_daily_weekly_progress("api-key-dw-e", &["worldbosses"], true)
            .await
            .unwrap_err();
        assert!(matches!(total_err, CoreError::ApiError { status: 503, .. }));

        // 4. Empty string & too-many categories rejected
        assert!(
            client
                .get_daily_weekly_progress("api-key-dw-e", &[""], false)
                .await
                .is_err()
        );
        let too_many = vec!["raids"; MAX_DAILY_WEEKLY_CATEGORIES_INPUT + 1];
        assert!(
            client
                .get_daily_weekly_progress("api-key-dw-e", &too_many, false)
                .await
                .unwrap_err()
                .to_string()
                .contains("Too many category filters")
        );
    }

    #[tokio::test]
    async fn test_masteries_edge_cases_and_points_fallback() {
        let req_counts: Arc<std::sync::Mutex<HashMap<String, usize>>> =
            Arc::new(std::sync::Mutex::new(HashMap::new()));
        let counts_clone = req_counts.clone();
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();

        let client = Gw2Client::with_mock_responder(cache, move |path| {
            *counts_clone
                .lock()
                .unwrap()
                .entry(path.to_string())
                .or_insert(0) += 1;
            match path {
                "/tokeninfo" => Ok(serde_json::json!({
                    "id": "tok-m-edge",
                    "name": "m-edge",
                    "permissions": ["account", "progression"]
                })),
                "/masteries?ids=all" => Ok(serde_json::json!([
                    {
                        "id": 10,
                        "name": "Overflow Track",
                        "order": 1,
                        "region": "Tyria",
                        "levels": [
                            {"name": "Tier 1", "point_cost": 1},
                            {"name": "Tier 2", "point_cost": 3}
                        ]
                    },
                    {
                        "id": 11,
                        "name": "Empty Track",
                        "order": 2,
                        "region": "Tyria",
                        "levels": []
                    },
                    {
                        "id": 12,
                        "name": "Unstarted Track",
                        "order": 3,
                        "region": "Tyria",
                        "levels": [
                            {"name": "First Tier", "point_cost": 2}
                        ]
                    }
                ])),
                "/account/masteries" => Ok(serde_json::json!([
                    {"id": 10, "level": 99},
                    {"id": 11, "level": 0}
                ])),
                "/account/mastery/points" => Err(CoreError::ApiError {
                    status: 503,
                    message: "points outage".into(),
                }),
                other => Err(CoreError::ApiError {
                    status: 404,
                    message: format!("unexpected path: {other}"),
                }),
            }
        })
        .unwrap();

        let res = client
            .get_masteries("api-key-m-edge", None, None, false)
            .await
            .unwrap();
        assert!(res["mastery_points"].is_null());
        assert!(
            res["mastery_points_note"]
                .as_str()
                .unwrap()
                .contains("Could not load mastery point balances")
        );

        let tracks = res["tracks"].as_array().unwrap();
        // level: 99 clamped to max_levels = 2
        assert_eq!(tracks[0]["unlocked_levels"], 2);
        assert_eq!(tracks[0]["completed"], true);
        assert!(tracks[0]["next_locked_tier_point_cost"].is_null());
        // empty levels track is not marked completed and clamped to 0
        assert_eq!(tracks[1]["unlocked_levels"], 0);
        assert_eq!(tracks[1]["completed"], false);
        // unstarted track exposes next_locked_tier_point_cost
        assert_eq!(tracks[2]["next_locked_tier"], "First Tier");
        assert_eq!(tracks[2]["next_locked_tier_point_cost"], 2);

        // force_refresh refreshes /account/masteries but keeps /masteries?ids=all cached
        let _ = client
            .get_masteries("api-key-m-edge", None, None, true)
            .await
            .unwrap();
        assert_eq!(
            *req_counts
                .lock()
                .unwrap()
                .get("/account/masteries")
                .unwrap_or(&0),
            2
        );
        assert_eq!(
            *req_counts
                .lock()
                .unwrap()
                .get("/masteries?ids=all")
                .unwrap_or(&0),
            1
        );
    }

    #[test]
    fn test_owned_location_selection_parsing() {
        let empty: &[&str] = &[];
        assert_eq!(
            OwnedLocationSelection::parse(empty, true).unwrap(),
            OwnedLocationSelection {
                bank: true,
                materials: true,
                shared: true,
                all_characters: true,
                characters: vec![],
                explicit: false,
            }
        );
        assert_eq!(
            OwnedLocationSelection::parse(empty, false).unwrap(),
            OwnedLocationSelection {
                bank: true,
                materials: true,
                shared: true,
                all_characters: false,
                characters: vec![],
                explicit: false,
            }
        );

        // Case-insensitive keywords, trimming, and include_characters ignored when explicit
        let bm = OwnedLocationSelection::parse(&[" BANK ", "Materials"], true).unwrap();
        assert_eq!(
            bm,
            OwnedLocationSelection {
                bank: true,
                materials: true,
                shared: false,
                all_characters: false,
                characters: vec![],
                explicit: true,
            }
        );
        assert!(!bm.requires_characters_permission());

        // Named character preserves casing, trims whitespace, deduplicates case-insensitively
        let named = OwnedLocationSelection::parse(
            &[
                "Character:  Gunnar Ironbrew ",
                "character:gunnar ironbrew",
                "character:Astrid",
            ],
            false,
        )
        .unwrap();
        assert_eq!(
            named,
            OwnedLocationSelection {
                bank: false,
                materials: false,
                shared: false,
                all_characters: false,
                characters: vec!["Gunnar Ironbrew".to_string(), "Astrid".to_string()],
                explicit: true,
            }
        );
        assert!(named.requires_characters_permission());

        // Combining "characters" and "character:<name>" drops redundant individual characters
        let combined =
            OwnedLocationSelection::parse(&["characters", "character:Gunnar Ironbrew"], false)
                .unwrap();
        assert!(combined.all_characters);
        assert!(combined.characters.is_empty());
        assert!(combined.requires_characters_permission());

        // Invalid entries fail with descriptive errors
        for invalid in [
            vec![""],
            vec!["   "],
            vec!["vault"],
            vec!["bank", "bogus"],
            vec!["character:"],
            vec!["character:   "],
        ] {
            let err = OwnedLocationSelection::parse(&invalid, true).unwrap_err();
            assert!(
                matches!(err, CoreError::Other(_)),
                "Expected CoreError::Other for {invalid:?}, got {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_search_owned_items_locations_endpoint_selection_and_filtering() {
        let req_log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let log_clone = req_log.clone();

        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::with_mock_responder(cache, move |path| {
            log_clone.lock().unwrap().push(path.to_string());
            match path {
                "/tokeninfo" => Ok(serde_json::json!({
                    "id": "tok-loc",
                    "name": "test",
                    "permissions": ["account", "inventories", "characters"]
                })),
                "/account/bank" => Ok(serde_json::json!([{"id": 19721, "count": 50}, null])),
                "/account/materials" => Ok(serde_json::json!([
                    {"id": 19721, "category": 5, "count": 200},
                    {"id": 19976, "category": 5, "count": 30}
                ])),
                "/account/inventory" => Ok(serde_json::json!([{"id": 19976, "count": 10}])),
                "/characters?ids=all" => Ok(serde_json::json!([
                    {
                        "name": "Gunnar Ironbrew",
                        "race": "Norn",
                        "gender": "Male",
                        "profession": "Guardian",
                        "level": 80,
                        "bags": [{
                            "id": 8932,
                            "size": 20,
                            "inventory": [
                                {"id": 19721, "count": 5},
                                {"id": 19976, "count": 3}
                            ]
                        }]
                    },
                    {
                        "name": "Astrid",
                        "race": "Human",
                        "gender": "Female",
                        "profession": "Mesmer",
                        "level": 80,
                        "bags": [{
                            "id": 8932,
                            "size": 20,
                            "inventory": [{"id": 19721, "count": 7}]
                        }]
                    }
                ])),
                "/characters/Gunnar%20Ironbrew/inventory" => Ok(serde_json::json!({
                    "bags": [{
                        "id": 8932,
                        "size": 20,
                        "inventory": [
                            {"id": 19721, "count": 5},
                            {"id": 19976, "count": 3}
                        ]
                    }]
                })),
                "/characters/Astrid/inventory" => Ok(serde_json::json!({
                    "bags": [{
                        "id": 8932,
                        "size": 20,
                        "inventory": [{"id": 19721, "count": 7}]
                    }]
                })),
                "/characters/Missing%20Hero/inventory" => Err(CoreError::ApiError {
                    status: 404,
                    message: "no such id".into(),
                }),
                p if p.starts_with("/items?ids=") => {
                    Ok(serde_json::to_value(mock_items_for_path(p)).unwrap())
                }
                other => Err(CoreError::ApiError {
                    status: 404,
                    message: format!("unexpected path: {other}"),
                }),
            }
        })
        .unwrap();

        let take_log = || -> Vec<String> { std::mem::take(&mut *req_log.lock().unwrap()) };

        // 1. Invalid location fails fast before touching any endpoint (including /tokeninfo)
        let invalid_err = client
            .search_owned_items("loc-key", &["19721"], true, &["vault"], false)
            .await
            .unwrap_err();
        assert!(matches!(invalid_err, CoreError::Other(ref msg) if msg.contains("vault")));
        assert!(take_log().is_empty());

        // 2. ["bank", "materials"] skips /account/inventory and all character endpoints
        let bm = client
            .search_owned_items(
                "loc-key",
                &["19721", "19976"],
                true,
                &["bank", "materials"],
                false,
            )
            .await
            .unwrap();
        let bm_reqs = take_log();
        assert!(bm_reqs.iter().any(|p| p == "/account/bank"));
        assert!(bm_reqs.iter().any(|p| p == "/account/materials"));
        assert!(!bm_reqs.iter().any(|p| p == "/account/inventory"));
        assert!(!bm_reqs.iter().any(|p| p.starts_with("/characters")));
        assert_eq!(bm[0].matches[0].total_count, 250);
        assert_eq!(bm[0].matches[0].locations.len(), 2);
        assert_eq!(bm[1].matches[0].total_count, 30);
        assert_eq!(bm[1].matches[0].locations[0].location, "Material Storage");

        // 3. ["shared"] only hits /account/inventory
        let shared = client
            .search_owned_items("loc-key", &["19721", "19976"], true, &["shared"], true)
            .await
            .unwrap();
        let shared_reqs = take_log();
        assert!(shared_reqs.iter().any(|p| p == "/account/inventory"));
        assert!(!shared_reqs.iter().any(|p| p == "/account/bank"));
        assert!(!shared_reqs.iter().any(|p| p == "/account/materials"));
        assert!(!shared_reqs.iter().any(|p| p.starts_with("/characters")));
        assert_eq!(shared[0].match_count, 0);
        assert_eq!(shared[1].matches[0].total_count, 10);
        assert_eq!(
            shared[1].matches[0].locations[0].location,
            "Shared Inventory"
        );

        // 4. ["bank", "character:Gunnar Ironbrew"] hits /account/bank + /characters/Gunnar%20Ironbrew/inventory
        //    and skips /characters?ids=all even when include_characters is false
        let bank_char = client
            .search_owned_items(
                "loc-key",
                &["19721", "19976"],
                false,
                &["bank", "character:Gunnar Ironbrew"],
                true,
            )
            .await
            .unwrap();
        let bank_char_reqs = take_log();
        assert!(bank_char_reqs.iter().any(|p| p == "/account/bank"));
        assert!(
            bank_char_reqs
                .iter()
                .any(|p| p == "/characters/Gunnar%20Ironbrew/inventory")
        );
        assert!(!bank_char_reqs.iter().any(|p| p == "/characters?ids=all"));
        assert!(!bank_char_reqs.iter().any(|p| p == "/account/materials"));
        assert!(!bank_char_reqs.iter().any(|p| p == "/account/inventory"));
        assert_eq!(bank_char[0].matches[0].total_count, 55); // Bank(50) + Gunnar(5)
        assert_eq!(bank_char[1].matches[0].total_count, 3);
        assert_eq!(
            bank_char[1].matches[0].locations[0].location,
            "Character: Gunnar Ironbrew"
        );

        // 5. Multiple named characters hit only their per-character inventory endpoints
        let two_chars = client
            .search_owned_items(
                "loc-key",
                &["19721"],
                true,
                &["character:Gunnar Ironbrew", "character:Astrid"],
                true,
            )
            .await
            .unwrap();
        let two_chars_reqs = take_log();
        assert!(
            two_chars_reqs
                .iter()
                .any(|p| p == "/characters/Gunnar%20Ironbrew/inventory")
        );
        assert!(
            two_chars_reqs
                .iter()
                .any(|p| p == "/characters/Astrid/inventory")
        );
        assert!(!two_chars_reqs.iter().any(|p| p == "/characters?ids=all"));
        assert!(!two_chars_reqs.iter().any(|p| p.starts_with("/account/")));
        assert_eq!(two_chars[0].matches[0].total_count, 12); // Astrid(7) + Gunnar(5)

        // 6. ["characters", "character:Gunnar Ironbrew"] fetches only /characters?ids=all (no double count)
        let all_chars = client
            .search_owned_items(
                "loc-key",
                &["19721"],
                true,
                &["characters", "character:Gunnar Ironbrew"],
                true,
            )
            .await
            .unwrap();
        let all_chars_reqs = take_log();
        assert!(all_chars_reqs.iter().any(|p| p == "/characters?ids=all"));
        assert!(
            !all_chars_reqs
                .iter()
                .any(|p| p == "/characters/Gunnar%20Ironbrew/inventory")
        );
        assert!(!all_chars_reqs.iter().any(|p| p.starts_with("/account/")));
        assert_eq!(all_chars[0].matches[0].total_count, 12); // Astrid(7) + Gunnar(5)

        // 7. Unknown named character returns CoreError::NotFound with character name
        let missing_err = client
            .search_owned_items(
                "loc-key",
                &["19721"],
                true,
                &["character:Missing Hero"],
                true,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(missing_err, CoreError::NotFound(ref msg) if msg.contains("Missing Hero")),
            "Expected NotFound mentioning Missing Hero, got {missing_err:?}"
        );
    }

    #[tokio::test]
    async fn test_search_owned_items_locations_permissions() {
        let req_log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let log_clone = req_log.clone();

        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::with_mock_responder(cache, move |path| {
            log_clone.lock().unwrap().push(path.to_string());
            match path {
                "/tokeninfo" => Ok(serde_json::json!({
                    "id": "tok-inv-only",
                    "name": "inventories-only",
                    "permissions": ["account", "inventories"]
                })),
                "/account/bank" => Ok(serde_json::json!([{"id": 19721, "count": 25}])),
                "/account/materials" => Ok(serde_json::json!([])),
                "/account/inventory" => Ok(serde_json::json!([])),
                p if p.starts_with("/items?ids=") => {
                    Ok(serde_json::to_value(mock_items_for_path(p)).unwrap())
                }
                other => Err(CoreError::ApiError {
                    status: 404,
                    message: format!("unexpected path: {other}"),
                }),
            }
        })
        .unwrap();

        // 1. Default locations gracefully skips characters when 'characters' scope is absent
        let no_locations: &[&str] = &[];
        let res = client
            .search_owned_items("inv-only-key", &["19721"], true, no_locations, false)
            .await
            .unwrap();
        assert_eq!(res[0].matches[0].total_count, 25);
        assert!(
            !req_log
                .lock()
                .unwrap()
                .iter()
                .any(|p| p.starts_with("/characters"))
        );

        // 2. Explicit account-only locations succeed without 'characters' scope
        let bank_only = client
            .search_owned_items("inv-only-key", &["19721"], true, &["bank"], false)
            .await
            .unwrap();
        assert_eq!(bank_only[0].matches[0].total_count, 25);

        // 3. Explicit "characters" or "character:<name>" fails with MissingPermission("characters")
        let err_all = client
            .search_owned_items("inv-only-key", &["19721"], true, &["characters"], false)
            .await
            .unwrap_err();
        assert!(matches!(err_all, CoreError::MissingPermission(ref s) if s == "characters"));

        let err_one = client
            .search_owned_items(
                "inv-only-key",
                &["19721"],
                true,
                &["bank", "character:Gunnar"],
                false,
            )
            .await
            .unwrap_err();
        assert!(matches!(err_one, CoreError::MissingPermission(ref s) if s == "characters"));
        assert!(
            !req_log
                .lock()
                .unwrap()
                .iter()
                .any(|p| p.starts_with("/characters"))
        );
    }

    #[tokio::test]
    async fn test_get_legendary_armory_filters_caching_and_fallback() {
        let req_log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let log_clone = req_log.clone();

        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::with_mock_responder(cache, move |path| {
            log_clone.lock().unwrap().push(path.to_string());
            match path {
                "/tokeninfo" => Ok(serde_json::json!({
                    "id": "tok-armory",
                    "name": "armory-key",
                    "permissions": ["account", "inventories", "unlocks"]
                })),
                "/account/legendaryarmory" => Ok(serde_json::json!([
                    {"id": 30699, "count": 1},
                    {"id": 84578, "count": 1},
                    {"id": 91536, "count": 6},
                    {"id": 101582, "count": 1}
                ])),
                "/legendaryarmory?ids=all" => Ok(serde_json::json!([
                    {"id": 30699, "max_count": 4},
                    {"id": 84578, "max_count": 1},
                    {"id": 91536, "max_count": 7},
                    {"id": 101582, "max_count": 1}
                ])),
                p if p.starts_with("/items?ids=") => Ok(serde_json::json!([
                    {
                        "id": 30699,
                        "name": "Bolt",
                        "type": "Weapon",
                        "rarity": "Legendary",
                        "level": 80,
                        "details": {"type": "Sword"}
                    },
                    {
                        "id": 84578,
                        "name": "Triumphant Hero's Brigandine",
                        "type": "Armor",
                        "rarity": "Legendary",
                        "level": 80,
                        "details": {"type": "Coat", "weight_class": "Medium"}
                    },
                    {
                        "id": 91536,
                        "name": "Legendary Rune",
                        "type": "UpgradeComponent",
                        "rarity": "Legendary",
                        "level": 80,
                        "details": {"type": "Rune"}
                    },
                    {
                        "id": 101582,
                        "name": "Legendary Relic",
                        "type": "Relic",
                        "rarity": "Legendary",
                        "level": 80
                    }
                ])),
                other => Err(CoreError::ApiError {
                    status: 404,
                    message: format!("unexpected path: {other}"),
                }),
            }
        })
        .unwrap();

        let count_req = |target: &str| {
            req_log
                .lock()
                .unwrap()
                .iter()
                .filter(|p| p.as_str() == target)
                .count()
        };

        // 1. Unfiltered returns all 4 items with summary totals & max_count
        let all = client
            .get_legendary_armory("armory-key", None, None, false)
            .await
            .unwrap();
        assert_eq!(all["summary"]["total_unlocked_items"], 4);
        assert_eq!(all["summary"]["total_copies"], 9);
        assert_eq!(all["summary"]["matched_items"], 4);
        assert_eq!(all["summary"]["by_type"]["Weapon"], 1);
        assert_eq!(all["summary"]["by_type"]["Armor"], 1);
        assert_eq!(all["summary"]["by_type"]["UpgradeComponent"], 1);
        assert_eq!(all["summary"]["by_type"]["Relic"], 1);
        let items = all["items"].as_array().unwrap();
        assert_eq!(items.len(), 4);
        // Sorted by type: Armor, Relic, UpgradeComponent, Weapon
        assert_eq!(items[0]["name"], "Triumphant Hero's Brigandine");
        assert_eq!(items[0]["weight_class"], "Medium");
        assert_eq!(items[0]["fully_maxed"], true);
        assert_eq!(items[3]["name"], "Bolt");
        assert_eq!(items[3]["subtype"], "Sword");
        assert_eq!(items[3]["count"], 1);
        assert_eq!(items[3]["max_count"], 4);
        assert_eq!(items[3]["fully_maxed"], false);
        assert_eq!(count_req("/account/legendaryarmory"), 1);

        // 2. Category alias filtering ("weapons", "runes", "medium") uses cached account snapshot
        let weapons = client
            .get_legendary_armory("armory-key", Some("weapons"), None, false)
            .await
            .unwrap();
        assert_eq!(weapons["summary"]["matched_items"], 1);
        assert_eq!(weapons["summary"]["total_unlocked_items"], 4);
        assert_eq!(weapons["items"][0]["name"], "Bolt");
        assert_eq!(count_req("/account/legendaryarmory"), 1);

        let runes = client
            .get_legendary_armory("armory-key", Some("runes"), None, false)
            .await
            .unwrap();
        assert_eq!(runes["summary"]["matched_items"], 1);
        assert_eq!(runes["items"][0]["name"], "Legendary Rune");

        let by_query = client
            .get_legendary_armory("armory-key", None, Some("30699"), false)
            .await
            .unwrap();
        assert_eq!(by_query["summary"]["matched_items"], 1);
        assert_eq!(by_query["items"][0]["name"], "Bolt");

        // 3. force_refresh re-fetches /account/legendaryarmory
        let _ = client
            .get_legendary_armory("armory-key", None, None, true)
            .await
            .unwrap();
        assert_eq!(count_req("/account/legendaryarmory"), 2);

        // 4. Static /legendaryarmory?ids=all failure degrades gracefully on fresh cache
        let cache2 = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client2 = Gw2Client::with_mock_responder(cache2, move |path| match path {
            "/tokeninfo" => Ok(serde_json::json!({
                "id": "tok-armory-2",
                "name": "armory-key-2",
                "permissions": ["inventories", "unlocks"]
            })),
            "/account/legendaryarmory" => Ok(serde_json::json!([{"id": 30699, "count": 2}])),
            "/legendaryarmory?ids=all" => Err(CoreError::ApiError {
                status: 503,
                message: "upstream unavailable".into(),
            }),
            p if p.starts_with("/items?ids=") => Ok(serde_json::json!([{
                "id": 30699,
                "name": "Bolt",
                "type": "Weapon",
                "rarity": "Legendary",
                "level": 80,
                "details": {"type": "Sword"}
            }])),
            other => Err(CoreError::ApiError {
                status: 404,
                message: format!("unexpected path: {other}"),
            }),
        })
        .unwrap();
        let fallback = client2
            .get_legendary_armory("armory-key-2", None, None, false)
            .await
            .unwrap();
        assert_eq!(fallback["items"][0]["count"], 2);
        assert!(fallback["items"][0]["max_count"].is_null());
        assert!(fallback["definitions_note"].as_str().unwrap().contains("max_count"));
    }

    #[tokio::test]
    async fn test_get_legendary_armory_permissions() {
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::with_mock_responder(cache, |path| match path {
            "/tokeninfo" => Ok(serde_json::json!({
                "id": "tok-no-unlocks",
                "name": "inv-only",
                "permissions": ["account", "inventories"]
            })),
            other => Err(CoreError::ApiError {
                status: 404,
                message: format!("unexpected path: {other}"),
            }),
        })
        .unwrap();

        let err = client
            .get_legendary_armory("inv-only", None, None, false)
            .await
            .unwrap_err();
        assert!(matches!(err, CoreError::MissingPermission(ref s) if s == "unlocks"));
    }

    #[tokio::test]
    async fn test_get_character_details_with_equipment_and_build_tabs() {
        let req_log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let log_clone = req_log.clone();

        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::with_mock_responder(cache, move |path| {
            log_clone.lock().unwrap().push(path.to_string());
            match path {
                "/tokeninfo" => Ok(serde_json::json!({
                    "id": "tok-tabs",
                    "name": "full-key",
                    "permissions": ["account", "characters", "builds"]
                })),
                "/characters/Gunnar%20Ironbrew" => Ok(serde_json::json!({
                    "name": "Gunnar Ironbrew",
                    "race": "Norn",
                    "gender": "Male",
                    "profession": "Engineer",
                    "level": 80,
                    "age": 3600,
                    "created": "2026-06-08T10:08:00Z",
                    "deaths": 10,
                    "crafting": [],
                    "equipment": [
                        {"id": 30699, "slot": "WeaponA1", "location": "EquippedFromLegendaryArmory", "upgrades": [24615]}
                    ]
                })),
                "/characters/Gunnar%20Ironbrew/equipmenttabs?tabs=all" => Ok(serde_json::json!([
                    {
                        "tab": 2,
                        "name": "Heal Mech",
                        "is_active": false,
                        "equipment": [
                            {"id": 46767, "slot": "WeaponA1", "location": "Armory"}
                        ]
                    },
                    {
                        "tab": 1,
                        "name": "Power Holo",
                        "is_active": true,
                        "equipment": [
                            {"id": 30699, "slot": "WeaponA1", "location": "EquippedFromLegendaryArmory", "upgrades": [24615]}
                        ]
                    }
                ])),
                "/characters/Gunnar%20Ironbrew/buildtabs?tabs=all" => Ok(serde_json::json!([
                    {
                        "tab": 1,
                        "is_active": true,
                        "build": {
                            "name": "Power Holo",
                            "profession": "Engineer",
                            "specializations": [
                                {"id": 6, "traits": [1882, null, 1947]},
                                {"id": 57, "traits": [2106, 2115, 2137]},
                                {"id": null, "traits": [null, null, null]}
                            ],
                            "skills": {
                                "heal": 5857,
                                "utilities": [5818, null, 5821],
                                "elite": 30800
                            }
                        }
                    }
                ])),
                "/specializations?ids=all" => Ok(serde_json::json!([
                    {"id": 6, "name": "Explosives", "profession": "Engineer", "elite": false},
                    {"id": 57, "name": "Holosmith", "profession": "Engineer", "elite": true}
                ])),
                p if p.starts_with("/traits?ids=") => Ok(serde_json::json!([
                    {"id": 1882, "name": "Glass Cannon"},
                    {"id": 1947, "name": "Big Boomer"},
                    {"id": 2106, "name": "Solar Focusing Lens"},
                    {"id": 2115, "name": "Crystal Configuration: Eclipse"},
                    {"id": 2137, "name": "Photonic Blasting Module"}
                ])),
                p if p.starts_with("/skills?ids=") => Ok(serde_json::json!([
                    {"id": 5857, "name": "Healing Turret"},
                    {"id": 5818, "name": "Rifle Turret"},
                    {"id": 5821, "name": "Throw Mine"},
                    {"id": 30800, "name": "Prime Light Beam"}
                ])),
                p if p.starts_with("/items?ids=") => Ok(serde_json::json!([
                    {
                        "id": 30699,
                        "name": "Bolt",
                        "type": "Weapon",
                        "rarity": "Legendary",
                        "level": 80,
                        "details": {"type": "Sword"}
                    },
                    {
                        "id": 46767,
                        "name": "Zojja's Flanged Mace",
                        "type": "Weapon",
                        "rarity": "Ascended",
                        "level": 80,
                        "details": {"type": "Mace"}
                    },
                    {
                        "id": 24615,
                        "name": "Superior Sigil of Force",
                        "type": "UpgradeComponent",
                        "rarity": "Exotic",
                        "level": 60,
                        "details": {"type": "Sigil"}
                    }
                ])),
                other => Err(CoreError::ApiError {
                    status: 404,
                    message: format!("unexpected path: {other}"),
                }),
            }
        })
        .unwrap();

        let res = client
            .get_character_details("full-key", "Gunnar Ironbrew", true, false)
            .await
            .unwrap();

        // Top-level equipment includes type/subtype/location
        assert_eq!(res["equipment"][0]["name"], "Bolt");
        assert_eq!(res["equipment"][0]["type"], "Weapon");
        assert_eq!(res["equipment"][0]["subtype"], "Sword");
        assert_eq!(res["equipment"][0]["location"], "EquippedFromLegendaryArmory");

        // Equipment tabs sorted by tab number (1 then 2)
        let eq_tabs = res["equipment_tabs"].as_array().unwrap();
        assert_eq!(eq_tabs.len(), 2);
        assert_eq!(eq_tabs[0]["tab"], 1);
        assert_eq!(eq_tabs[0]["name"], "Power Holo");
        assert_eq!(eq_tabs[0]["is_active"], true);
        assert_eq!(eq_tabs[0]["equipment"][0]["subtype"], "Sword");
        assert_eq!(eq_tabs[1]["tab"], 2);
        assert_eq!(eq_tabs[1]["name"], "Heal Mech");
        assert_eq!(eq_tabs[1]["equipment"][0]["subtype"], "Mace");
        assert_eq!(eq_tabs[1]["equipment"][0]["location"], "Armory");

        // Build tabs resolve elite spec, specializations, traits, skills, skipping null slots
        let build_tabs = res["build_tabs"].as_array().unwrap();
        assert_eq!(build_tabs.len(), 1);
        assert_eq!(build_tabs[0]["elite_specialization"], "Holosmith");
        let specs = build_tabs[0]["specializations"].as_array().unwrap();
        assert_eq!(specs.len(), 2);
        assert_eq!(specs[0]["name"], "Explosives");
        assert_eq!(specs[0]["traits"], serde_json::json!(["Glass Cannon", "Big Boomer"]));
        assert_eq!(specs[1]["name"], "Holosmith");
        assert_eq!(specs[1]["elite"], true);
        assert_eq!(build_tabs[0]["skills"]["heal"], "Healing Turret");
        assert_eq!(
            build_tabs[0]["skills"]["utilities"],
            serde_json::json!(["Rifle Turret", "Throw Mine"])
        );
        assert_eq!(build_tabs[0]["skills"]["elite"], "Prime Light Beam");

        // Single batched /items?ids= call covered both active equipment and inactive tabs
        let items_calls = req_log
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p.starts_with("/items?ids="))
            .count();
        assert_eq!(items_calls, 1);

        // include_tabs=false omits equipment_tabs & build_tabs
        let no_tabs = client
            .get_character_details("full-key", "Gunnar Ironbrew", false, false)
            .await
            .unwrap();
        assert!(no_tabs.get("equipment_tabs").is_none());
        assert!(no_tabs.get("build_tabs").is_none());
    }

    #[tokio::test]
    async fn test_get_character_details_without_builds_scope_degrades_gracefully() {
        let req_log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let log_clone = req_log.clone();

        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::with_mock_responder(cache, move |path| {
            log_clone.lock().unwrap().push(path.to_string());
            match path {
                "/tokeninfo" => Ok(serde_json::json!({
                    "id": "tok-char-only",
                    "name": "char-only",
                    "permissions": ["account", "characters"]
                })),
                "/characters/Astrid" => Ok(serde_json::json!({
                    "name": "Astrid",
                    "race": "Asura",
                    "gender": "Female",
                    "profession": "Elementalist",
                    "level": 80,
                    "age": 7200,
                    "created": "2025-01-01T00:00:00Z",
                    "deaths": 5,
                    "crafting": [],
                    "equipment": []
                })),
                other => Err(CoreError::ApiError {
                    status: 404,
                    message: format!("unexpected path: {other}"),
                }),
            }
        })
        .unwrap();

        let res = client
            .get_character_details("char-only", "Astrid", true, false)
            .await
            .unwrap();
        assert_eq!(res["name"], "Astrid");
        assert!(res["tabs_note"].as_str().unwrap().contains("builds"));
        assert!(res.get("equipment_tabs").is_none());
        assert!(res.get("build_tabs").is_none());
        assert!(
            !req_log
                .lock()
                .unwrap()
                .iter()
                .any(|p| p.contains("equipmenttabs") || p.contains("buildtabs"))
        );

        // Reject empty or dot-segment character names
        let empty_err = client
            .get_character_details("char-only", "  ", true, false)
            .await
            .unwrap_err();
        assert!(matches!(empty_err, CoreError::Other(_)));
        let dot_err = client
            .get_character_details("char-only", "..", true, false)
            .await
            .unwrap_err();
        assert!(matches!(dot_err, CoreError::Other(_)));
    }

    #[tokio::test]
    async fn test_get_character_details_inventories_scope_and_null_tab_fields() {
        let req_log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let log_clone = req_log.clone();

        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::with_mock_responder(cache, move |path| {
            log_clone.lock().unwrap().push(path.to_string());
            match path {
                "/tokeninfo" => Ok(serde_json::json!({
                    "id": "tok-char-inv",
                    "name": "char-inv",
                    "permissions": ["account", "characters", "inventories"]
                })),
                "/characters/Astrid" => Ok(serde_json::json!({
                    "name": "Astrid",
                    "race": "Norn",
                    "gender": "Female",
                    "profession": "Guardian",
                    "level": 80,
                    "age": 3600,
                    "created": "2025-01-01T00:00:00Z",
                    "deaths": 1,
                    "crafting": [],
                    "equipment": []
                })),
                "/characters/Astrid/equipmenttabs?tabs=all" => Ok(serde_json::json!([
                    {
                        "tab": 1,
                        "name": null,
                        "is_active": true,
                        "equipment": [
                            {"id": 30699, "slot": null, "upgrades": null, "infusions": null}
                        ]
                    }
                ])),
                p if p.starts_with("/items?ids=") => Ok(serde_json::json!([{
                    "id": 30699,
                    "name": "Bolt",
                    "type": "Weapon",
                    "rarity": "Legendary",
                    "level": 80,
                    "details": {"type": "Sword"}
                }])),
                other => Err(CoreError::ApiError {
                    status: 404,
                    message: format!("unexpected path: {other}"),
                }),
            }
        })
        .unwrap();

        let res = client
            .get_character_details("char-inv", "Astrid", true, false)
            .await
            .unwrap();
        assert_eq!(res["equipment_tabs"].as_array().unwrap().len(), 1);
        assert_eq!(res["equipment_tabs"][0]["equipment"][0]["name"], "Bolt");
        assert!(res.get("build_tabs").is_none());
        assert!(res["build_tabs_note"].as_str().unwrap().contains("builds"));
        assert!(
            !req_log
                .lock()
                .unwrap()
                .iter()
                .any(|p| p.contains("buildtabs"))
        );

        // Also verify category matching precision (Sword != Greatsword, Spear == Harpoon != Speargun, punctuation != all)
        assert!(legendary_armory_category_matches("Weapon", Some("Sword"), None, &normalize_category_token("Sword")));
        assert!(!legendary_armory_category_matches("Weapon", Some("Greatsword"), None, &normalize_category_token("Sword")));
        assert!(legendary_armory_category_matches("Weapon", Some("Harpoon"), None, &normalize_category_token("Spear")));
        assert!(!legendary_armory_category_matches("Weapon", Some("Speargun"), None, &normalize_category_token("Spear")));
        assert!(legendary_armory_category_matches("Weapon", Some("Speargun"), None, &normalize_category_token("Harpoon Gun")));
        assert!(!legendary_armory_category_matches("Weapon", Some("Sword"), None, &normalize_category_token("!!!")));
        assert!(!legendary_armory_category_matches("Armor", Some("HelmAquatic"), Some("Light"), &normalize_category_token("Helm")));
        assert!(legendary_armory_category_matches("Armor", Some("HelmAquatic"), Some("Light"), &normalize_category_token("Aquabreather")));
    }

    #[tokio::test]
    async fn test_list_achievement_categories_filtering_ordering_and_cache() {
        let req_log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let log_clone = req_log.clone();

        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::with_mock_responder(cache, move |path| {
            log_clone.lock().unwrap().push(path.to_string());
            match path {
                "/achievements/groups?ids=all" => Ok(serde_json::json!([
                    {
                        "id": "GRP-FEST",
                        "name": "Festivals",
                        "description": "Seasonal festivals across Tyria.",
                        "order": 2,
                        "categories": [98, 200]
                    },
                    {
                        "id": "GRP-GEN",
                        "name": "General",
                        "description": "General achievements.",
                        "order": 1,
                        "categories": [1]
                    }
                ])),
                "/achievements/categories" => Ok(serde_json::json!([1, 98, 200, 999])),
                "/achievements/categories?ids=1,98,200,999" => Ok(serde_json::json!([
                    {
                        "id": 1,
                        "name": "Slayer",
                        "description": "Defeat enemies.",
                        "order": 1,
                        "achievements": [10, 11]
                    },
                    {
                        "id": 98,
                        "name": "Wintersday Traditions",
                        "description": "Celebrate Wintersday in Divinity's Reach.",
                        "order": 2,
                        "achievements": [2784, 2785, 2786]
                    },
                    {
                        "id": 200,
                        "name": "Winter's Presence",
                        "description": "Craft the shoulder skin.",
                        "order": 1,
                        "achievements": [2787]
                    },
                    {
                        "id": 999,
                        "name": "Wintersday Bonus",
                        "description": "Ungrouped bonus category.",
                        "order": 5,
                        "achievements": [3000]
                    }
                ])),
                other => Err(CoreError::ApiError {
                    status: 404,
                    message: format!("unexpected path: {other}"),
                }),
            }
        })
        .unwrap();

        // 1. Unfiltered listing returns groups sorted by order and categories sorted by order
        let all = client.list_achievement_categories(None, None).await.unwrap();
        assert_eq!(all["group_count"], 2);
        assert_eq!(all["category_count"], 3);
        assert_eq!(all["groups"][0]["name"], "General");
        assert_eq!(all["groups"][1]["name"], "Festivals");
        assert_eq!(all["groups"][1]["categories"][0]["name"], "Winter's Presence");
        assert_eq!(all["groups"][1]["categories"][1]["name"], "Wintersday Traditions");
        assert_eq!(all["groups"][1]["categories"][1]["achievement_count"], 3);

        // 2. Query filter matches across groups + surfaces ungrouped matching categories (uses cache!)
        let filtered = client
            .list_achievement_categories(None, Some("wintersday"))
            .await
            .unwrap();
        assert_eq!(filtered["group_count"], 2);
        assert_eq!(filtered["category_count"], 2);
        assert_eq!(filtered["groups"][0]["name"], "Festivals");
        assert_eq!(filtered["groups"][0]["categories"][0]["id"], 98);
        assert_eq!(filtered["groups"][1]["name"], "Ungrouped");
        assert_eq!(filtered["groups"][1]["categories"][0]["id"], 999);

        // 3. Group filter narrows to Festivals only
        let fest = client
            .list_achievement_categories(Some("festivals"), None)
            .await
            .unwrap();
        assert_eq!(fest["group_count"], 1);
        assert_eq!(fest["category_count"], 2);

        // Static catalog should have been fetched only once across all 3 calls
        assert_eq!(
            req_log
                .lock()
                .unwrap()
                .iter()
                .filter(|p| p.as_str() == "/achievements/groups?ids=all")
                .count(),
            1
        );
        assert_eq!(
            req_log
                .lock()
                .unwrap()
                .iter()
                .filter(|p| p.as_str() == "/achievements/categories")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn test_get_achievement_category_resolves_bits_rewards_prereqs_ap_and_filters() {
        let req_log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let log_clone = req_log.clone();

        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::with_mock_responder(cache, move |path| {
            log_clone.lock().unwrap().push(path.to_string());
            match path {
                "/tokeninfo" => Ok(serde_json::json!({
                    "id": "tok-wintersday",
                    "name": "wintersday-key",
                    "permissions": ["account", "progression"]
                })),
                "/achievements/categories" => Ok(serde_json::json!([98, 99])),
                "/achievements/categories?ids=98,99" => Ok(serde_json::json!([
                    {
                        "id": 98,
                        "name": "Wintersday Traditions",
                        "description": "Wintersday festivities.",
                        "order": 1,
                        "achievements": [1001, 1002, 1003, 1004]
                    },
                    {
                        "id": 99,
                        "name": "Wintersday Daily",
                        "description": "Daily Wintersday.",
                        "order": 2,
                        "achievements": []
                    }
                ])),
                "/achievements/categories/98" => Ok(serde_json::json!({
                    "id": 98,
                    "name": "Wintersday Traditions",
                    "description": "Wintersday festivities.",
                    "order": 1,
                    "achievements": [1001, 1002, 1003, 1004],
                    "tomorrow": [2001]
                })),
                "/account/achievements" => Ok(serde_json::json!([
                    // 1001: incomplete ItemSet collection with 1 of 3 bits done
                    {"id": 1001, "current": 1, "max": 3, "done": false, "bits": [0]},
                    // 1002: completed non-repeatable collection (GW2 omits bits when done!)
                    {"id": 1002, "current": 2, "max": 2, "done": true},
                    // 1003: repeatable with point_cap 50, repeated 2 times (20 AP earned, 30 AP remaining)
                    {"id": 1003, "current": 0, "max": 1, "done": true, "repeated": 2},
                    // 1004: NOT in /account/achievements at all (0 progress!)
                    // 900: prerequisite achievement that IS done
                    {"id": 900, "current": 1, "max": 1, "done": true}
                ])),
                "/achievements?ids=1001,1002,1003,1004" => Ok(serde_json::json!([
                    {
                        "id": 1001,
                        "name": "Winter's Presence",
                        "description": "Collect festive items.",
                        "requirement": "Unlock all 3 items.",
                        "type": "ItemSet",
                        "flags": ["RequiresUnlock"],
                        "tiers": [{"count": 3, "points": 10}],
                        "prerequisites": [900],
                        "rewards": [
                            {"type": "Item", "id": 77650, "count": 1},
                            {"type": "Title", "id": 42},
                            {"type": "Coins", "count": 25000}
                        ],
                        "bits": [
                            {"type": "Item", "id": 77651},
                            {"type": "Skin", "id": 6245},
                            {"type": "Minipet", "id": 310}
                        ]
                    },
                    {
                        "id": 1002,
                        "name": "Warming Grawnk's Heart",
                        "description": "Feed Grawnk.",
                        "requirement": "Feed Grawnk twice.",
                        "type": "ItemSet",
                        "flags": [],
                        "tiers": [{"count": 2, "points": 5}],
                        "bits": [
                            {"type": "Text", "text": "Day 1"},
                            {"type": "Text", "text": "Day 2"}
                        ]
                    },
                    {
                        "id": 1003,
                        "name": "Wintersday Traditions Annual",
                        "description": "Complete annual meta.",
                        "requirement": "Complete 3 activities.",
                        "type": "Default",
                        "flags": ["Repeatable"],
                        "tiers": [{"count": 1, "points": 10}],
                        "point_cap": 50,
                        "bits": []
                    },
                    {
                        "id": 1004,
                        "name": "Unstarted Bell Maestro",
                        "description": "Play notes in Bell Choir.",
                        "requirement": "Hit 100 notes.",
                        "type": "Default",
                        "flags": [],
                        "tiers": [{"count": 50, "points": 2}, {"count": 100, "points": 3}],
                        "bits": [{"type": "Text", "text": "Play a song"}]
                    }
                ])),
                "/achievements?ids=900" => Ok(serde_json::json!([
                    {
                        "id": 900,
                        "name": "Grawnk Munch",
                        "description": "Prereq.",
                        "requirement": "Start chain."
                    }
                ])),
                p if p.starts_with("/items?ids=") => Ok(serde_json::json!([
                    {"id": 77650, "name": "Winter's Presence", "type": "Armor", "rarity": "Exotic", "level": 80},
                    {"id": 77651, "name": "Magnanimous Choir Bell", "type": "Gizmo", "rarity": "Exotic", "level": 0}
                ])),
                "/skins?ids=6245" => Ok(serde_json::json!([
                    {"id": 6245, "name": "Rime-Rimmed Mariner's Rebreather"}
                ])),
                "/minis?ids=310" => Ok(serde_json::json!([
                    {"id": 310, "name": "Mini Snowman"}
                ])),
                "/titles?ids=42" => Ok(serde_json::json!([
                    {"id": 42, "name": "The Jovial"}
                ])),
                other => Err(CoreError::ApiError {
                    status: 404,
                    message: format!("unexpected path: {other}"),
                }),
            }
        })
        .unwrap();

        // 1. Ambiguous category name returns helpful error listing candidate IDs
        let ambig = client
            .get_achievement_category(Some("tok"), "Wintersday", false, false, true, false)
            .await
            .unwrap_err();
        let ambig_msg = ambig.to_string();
        assert!(ambig_msg.contains("98"));
        assert!(ambig_msg.contains("99"));

        // 2. Exact name match with account progress includes unstarted 1004, resolves bits/rewards/prereqs, and computes AP summary
        let full = client
            .get_achievement_category(Some("tok"), "Wintersday Traditions", false, false, true, false)
            .await
            .unwrap();
        assert_eq!(full["category_id"], 98);
        assert_eq!(full["total_achievements"], 4);
        assert_eq!(full["returned_achievements"], 4);
        assert_eq!(full["account_progress_included"], true);
        assert_eq!(full["tomorrow_achievement_ids"], serde_json::json!([2001]));

        // Summary: 1002 completed (5 AP), 1001 in-progress (0/10 AP), 1003 repeatable in-progress (20/50 AP), 1004 not started (0/5 AP)
        assert_eq!(full["summary"]["completed_count"], 1);
        assert_eq!(full["summary"]["in_progress_count"], 2);
        assert_eq!(full["summary"]["not_started_count"], 1);
        assert_eq!(full["summary"]["earned_ap"], 25);
        assert_eq!(full["summary"]["remaining_ap"], 45);
        assert_eq!(full["summary"]["has_uncapped_repeatable_ap"], false);

        // 1001: resolved bits (Item, Skin, Minipet), prereq (900 done=true), rewards (Item, Title, Coins)
        let a1001 = &full["achievements"][0];
        assert_eq!(a1001["id"], 1001);
        assert_eq!(a1001["completed_bits_count"], 1);
        assert_eq!(a1001["total_bits_count"], 3);
        assert_eq!(a1001["bits"][0]["name"], "Magnanimous Choir Bell");
        assert_eq!(a1001["bits"][0]["done"], true);
        assert_eq!(a1001["bits"][1]["name"], "Rime-Rimmed Mariner's Rebreather");
        assert_eq!(a1001["bits"][1]["done"], false);
        assert_eq!(a1001["bits"][2]["name"], "Mini Snowman");
        assert_eq!(a1001["bits"][2]["done"], false);
        assert_eq!(a1001["prerequisites"][0]["id"], 900);
        assert_eq!(a1001["prerequisites"][0]["name"], "Grawnk Munch");
        assert_eq!(a1001["prerequisites"][0]["done"], true);
        assert_eq!(a1001["rewards"][0]["name"], "Winter's Presence");
        assert_eq!(a1001["rewards"][1]["name"], "The Jovial");
        assert_eq!(a1001["rewards"][2]["formatted"], "2g 50s 00c");

        // 1002: completed non-repeatable has completed_bits_count == 2 and omits redundant bits list
        let a1002 = &full["achievements"][1];
        assert_eq!(a1002["done"], true);
        assert_eq!(a1002["completed_bits_count"], 2);
        assert_eq!(a1002["total_bits_count"], 2);
        assert!(a1002.get("bits").is_none());

        // 1003: repeatable shows repeated=2, point_cap=50, earned_points=20, remaining_points=30
        let a1003 = &full["achievements"][2];
        assert_eq!(a1003["repeatable"], true);
        assert_eq!(a1003["repeated"], 2);
        assert_eq!(a1003["point_cap"], 50);
        assert_eq!(a1003["earned_points"], 20);
        assert_eq!(a1003["remaining_points"], 30);

        // 1004: unstarted 0-progress achievement IS surfaced with full bits and 5 remaining AP
        let a1004 = &full["achievements"][3];
        assert_eq!(a1004["id"], 1004);
        assert_eq!(a1004["done"], false);
        assert_eq!(a1004["earned_points"], 0);
        assert_eq!(a1004["remaining_points"], 5);
        assert_eq!(a1004["bits"][0]["text"], "Play a song");
        assert_eq!(a1004["bits"][0]["done"], false);

        // 3. only_incomplete=true drops completed non-repeatable 1002, keeps 1001, 1003 (30 AP left), and 1004
        let inc = client
            .get_achievement_category(Some("tok"), "98", true, false, false, false)
            .await
            .unwrap();
        assert_eq!(inc["total_achievements"], 4);
        assert_eq!(inc["returned_achievements"], 3);
        let inc_ids: Vec<u64> = inc["achievements"]
            .as_array()
            .unwrap()
            .iter()
            .map(|a| a["id"].as_u64().unwrap())
            .collect();
        assert_eq!(inc_ids, vec![1001, 1003, 1004]);
        // include_bits=false omits bits arrays
        assert!(inc["achievements"][0].get("bits").is_none());

        // 4. Unauthenticated mode still works and returns public achievements + bits without done flags
        // and reports only_incomplete=false with an explanatory note when requested without an API key
        let pub_res = client
            .get_achievement_category(None, "98", true, false, true, false)
            .await
            .unwrap();
        assert_eq!(pub_res["account_progress_included"], false);
        assert_eq!(pub_res["only_incomplete"], false);
        assert!(pub_res["only_incomplete_note"].as_str().unwrap().contains("progression"));
        assert!(pub_res.get("summary").is_none());
        assert_eq!(pub_res["achievements"][0]["bits"][0]["name"], "Magnanimous Choir Bell");
        assert!(pub_res["achievements"][0]["bits"][0].get("done").is_none());
    }

    #[tokio::test]
    async fn test_get_achievement_category_duplicate_exact_names_bit_cap_and_404_negative_cache() {
        let req_log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let log_clone = req_log.clone();

        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::with_mock_responder(cache, move |path| {
            log_clone.lock().unwrap().push(path.to_string());
            match path {
                "/achievements/groups?ids=all" => Ok(serde_json::json!([
                    {
                        "id": "GRP-HIST",
                        "name": "Historical",
                        "order": 1,
                        "categories": [25]
                    },
                    {
                        "id": "GRP-FEST",
                        "name": "Festivals",
                        "order": 2,
                        "categories": [231]
                    }
                ])),
                "/achievements/categories" => Ok(serde_json::json!([25, 231, 76])),
                "/achievements/categories?ids=25,231,76" => Ok(serde_json::json!([
                    {"id": 25, "name": "Dragon Bash", "order": 1, "achievements": [1]},
                    {"id": 231, "name": "Dragon Bash", "order": 2, "achievements": [2]},
                    {"id": 76, "name": "Giant Collections", "order": 3, "achievements": [7001]}
                ])),
                "/achievements/categories/76" => Ok(serde_json::json!({
                    "id": 76,
                    "name": "Giant Collections",
                    "order": 3,
                    "achievements": [7001]
                })),
                "/achievements?ids=7001" => {
                    // Build an achievement with 501 Item bits (> MAX_CATEGORY_EXPANDED_BITS)
                    let bits: Vec<serde_json::Value> = (1..=501)
                        .map(|i| serde_json::json!({"type": "Item", "id": 80000 + i}))
                        .collect();
                    Ok(serde_json::json!([{
                        "id": 7001,
                        "name": "Huge Collection",
                        "type": "ItemSet",
                        "bits": bits
                    }]))
                }
                "/achievements/categories/999999" => Err(CoreError::ApiError {
                    status: 404,
                    message: "no such id".into(),
                }),
                other => Err(CoreError::ApiError {
                    status: 404,
                    message: format!("unexpected path: {other}"),
                }),
            }
        })
        .unwrap();

        // 1. Duplicate exact category names ("Dragon Bash") MUST return ambiguity error with both IDs & group names
        let dup_err = client
            .get_achievement_category(None, "Dragon Bash", false, false, true, false)
            .await
            .unwrap_err()
            .to_string();
        assert!(dup_err.contains("25") && dup_err.contains("Historical"));
        assert!(dup_err.contains("231") && dup_err.contains("Festivals"));

        // 2. Giant category (> MAX_CATEGORY_EXPANDED_BITS) omits bit expansion without fetching /items?ids=...
        let giant = client
            .get_achievement_category(None, "76", false, false, true, false)
            .await
            .unwrap();
        assert!(giant["bits_omitted_reason"].as_str().unwrap().contains("501"));
        assert!(giant["achievements"][0].get("bits").is_none());
        assert_eq!(giant["achievements"][0]["total_bits_count"], 501);
        assert!(
            !req_log
                .lock()
                .unwrap()
                .iter()
                .any(|p| p.starts_with("/items?ids=")),
            "Should not fetch item bits when MAX_CATEGORY_EXPANDED_BITS is exceeded"
        );

        // 3. Repeated 404 numeric category ID hits upstream only once thanks to 60s negative cache
        let err1 = client
            .get_achievement_category(None, "999999", false, false, true, false)
            .await
            .unwrap_err();
        let err2 = client
            .get_achievement_category(None, "999999", false, false, true, false)
            .await
            .unwrap_err();
        assert!(err1.to_string().contains("999999"));
        assert!(err2.to_string().contains("999999"));
        assert_eq!(
            req_log
                .lock()
                .unwrap()
                .iter()
                .filter(|p| p.as_str() == "/achievements/categories/999999")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn test_search_achievements_query_cap_and_blank_query_handling() {
        let req_log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let log_clone = req_log.clone();
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::with_mock_responder(cache, move |path| {
            log_clone.lock().unwrap().push(path.to_string());
            match path {
                "/tokeninfo" => Ok(serde_json::json!({
                    "id": "tok-cap",
                    "name": "cap-key",
                    "permissions": ["progression"]
                })),
                "/account/achievements" => Ok(serde_json::json!([
                    {"id": 100, "current": 1, "max": 1, "done": true}
                ])),
                other => Err(CoreError::ApiError {
                    status: 404,
                    message: format!("unexpected path: {other}"),
                }),
            }
        })
        .unwrap();

        // > MAX_ACHIEVEMENT_QUERIES rejected immediately
        let too_many: Vec<String> = (1..=51).map(|i| i.to_string()).collect();
        let cap_err = client
            .search_achievements("tok-cap", &too_many, true, false)
            .await
            .unwrap_err()
            .to_string();
        assert!(cap_err.contains("Too many achievement queries"));

        // Blank/whitespace queries return 0 matches and do NOT trigger /achievements?ids=...
        let blank_res = client
            .search_achievements("tok-cap", &["", "   "], true, false)
            .await
            .unwrap();
        assert_eq!(blank_res.len(), 2);
        assert_eq!(blank_res[0].match_count, 0);
        assert_eq!(blank_res[1].match_count, 0);
        assert!(
            !req_log
                .lock()
                .unwrap()
                .iter()
                .any(|p| p.starts_with("/achievements?ids="))
        );
    }

    #[test]
    fn test_compute_achievement_points_repeatable_edge_cases() {
        let rep = AchievementDef {
            id: 500,
            name: "Multi-tier Repeatable".into(),
            flags: vec!["Repeatable".into()],
            tiers: vec![
                AchievementTier { count: 5, points: 1 },
                AchievementTier { count: 10, points: 2 },
            ],
            point_cap: Some(15),
            bits: vec![AchievementBit {
                bit_type: "Text".into(),
                id: None,
                text: Some("Step".into()),
            }],
            ..Default::default()
        };

        // 2 completed repeats (6 AP) + current=6 (hits count=5 tier for +1 AP) = 7 AP earned, 8 left
        let prog_in_cycle = AccountAchievement {
            id: 500,
            current: Some(6),
            max: Some(10),
            done: true,
            bits: vec![],
            repeated: Some(2),
            unlocked: None,
        };
        assert_eq!(compute_achievement_points(&rep, Some(&prog_in_cycle)), (7, Some(8)));

        // current == max alongside repeated=2 must NOT double count the completed cycle
        let prog_at_max = AccountAchievement {
            id: 500,
            current: Some(10),
            max: Some(10),
            done: true,
            bits: vec![],
            repeated: Some(2),
            unlocked: None,
        };
        assert_eq!(compute_achievement_points(&rep, Some(&prog_at_max)), (6, Some(9)));

        // repeated=0 alongside current == max MUST still count the current cycle's tiers
        let prog_zero_repeats = AccountAchievement {
            id: 500,
            current: Some(10),
            max: Some(10),
            done: false,
            bits: vec![],
            repeated: Some(0),
            unlocked: None,
        };
        assert_eq!(compute_achievement_points(&rep, Some(&prog_zero_repeats)), (3, Some(12)));

        // Capped at point_cap=15 when repeated=10, EVEN when done flipped back to false mid-cycle!
        let prog_capped_mid_cycle = AccountAchievement {
            id: 500,
            current: Some(2),
            max: Some(10),
            done: false,
            bits: vec![],
            repeated: Some(10),
            unlocked: None,
        };
        assert_eq!(
            compute_achievement_points(&rep, Some(&prog_capped_mid_cycle)),
            (15, Some(0))
        );
        assert!(is_achievement_fully_complete(&rep, Some(&prog_capped_mid_cycle)));
        assert!(!should_include_bits(&rep, Some(&prog_capped_mid_cycle), true));
        assert!(!is_achievement_fully_complete(&rep, Some(&prog_in_cycle)));
        assert!(should_include_bits(&rep, Some(&prog_in_cycle), true));

        // Uncapped repeatable (point_cap = -1) returns remaining = None and is never fully complete
        let uncapped = AchievementDef {
            point_cap: Some(-1),
            ..rep
        };
        assert_eq!(compute_achievement_points(&uncapped, Some(&prog_in_cycle)), (7, None));
        assert!(!is_achievement_fully_complete(&uncapped, Some(&prog_in_cycle)));

        // "Pick 5 of 10" meta-achievement clamps implicit completed_bits_count to max=5
        let meta = AchievementDef {
            id: 600,
            name: "Pick 5 of 10 Meta".into(),
            bits: (0..10)
                .map(|i| AchievementBit {
                    bit_type: "Text".into(),
                    id: None,
                    text: Some(format!("Opt {i}")),
                })
                .collect(),
            ..Default::default()
        };
        let meta_done = AccountAchievement {
            id: 600,
            current: Some(5),
            max: Some(5),
            done: true,
            bits: vec![],
            repeated: None,
            unlocked: None,
        };
        let formatted = format_achievement_status(
            &meta,
            Some(&meta_done),
            true,
            true,
            None,
            &HashMap::new(),
            &AchievementResolutionContext::default(),
        );
        assert_eq!(formatted["completed_bits_count"], 5);
        assert_eq!(formatted["total_bits_count"], 10);
        assert!(formatted.get("bits").is_none());
    }

    #[tokio::test]
    async fn test_check_unlocks_skins_by_ids_and_cached_item_names() {
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        // Pre-populate item_cache with realistic GW2 schemas:
        // 1) Armor item with top-level `default_skin`
        // 2) Transmutation Consumable item with `details.skins` array
        cache
            .put_items(&[
                ItemInfo {
                    id: 77650,
                    name: "Rime-Rimmed Mariner's Rebreather".into(),
                    description: None,
                    item_type: "Armor".into(),
                    rarity: "Exotic".into(),
                    level: 80,
                    vendor_value: 0,
                    chat_link: None,
                    flags: vec![],
                    default_skin: Some(6245),
                    details: Some(serde_json::json!({"type": "HelmAquatic"})),
                },
                ItemInfo {
                    id: 77660,
                    name: "Winter's Presence Skin".into(),
                    description: None,
                    item_type: "Consumable".into(),
                    rarity: "Exotic".into(),
                    level: 0,
                    vendor_value: 0,
                    chat_link: None,
                    flags: vec![],
                    default_skin: None,
                    details: Some(serde_json::json!({
                        "type": "Transmutation",
                        "skins": [6577, 6583]
                    })),
                },
            ])
            .await
            .unwrap();

        let client = Gw2Client::with_mock_responder(cache, |path| match path {
            "/tokeninfo" => Ok(serde_json::json!({
                "id": "tok-skins",
                "name": "skins-key",
                "permissions": ["unlocks"]
            })),
            "/account/skins" => Ok(serde_json::json!([6245, 6577, 7000])),
            "/skins?ids=6245,6246" => Ok(serde_json::json!([
                {"id": 6245, "name": "Rime-Rimmed Mariner's Rebreather"},
                {"id": 6246, "name": "Winter's Presence"}
            ])),
            "/skins?ids=6245" => Ok(serde_json::json!([
                {"id": 6245, "name": "Rime-Rimmed Mariner's Rebreather"}
            ])),
            "/skins?ids=6577,6583" => Ok(serde_json::json!([
                {"id": 6577, "name": "Winter's Presence (Light)"},
                {"id": 6583, "name": "Winter's Presence (Medium)"}
            ])),
            p if p.starts_with("/skins?ids=") => Ok(serde_json::json!([])),
            other => Err(CoreError::ApiError {
                status: 404,
                message: format!("unexpected path: {other}"),
            }),
        })
        .unwrap();

        // 1. Comma-separated numeric skin IDs
        let by_ids = client
            .check_unlocks("tok-skins", "skins", Some("6245, 6246"), false)
            .await
            .unwrap();
        assert_eq!(by_ids["total_unlocked"], 3);
        assert_eq!(by_ids["matches"][0]["id"], 6245);
        assert_eq!(by_ids["matches"][0]["name"], "Rime-Rimmed Mariner's Rebreather");
        assert_eq!(by_ids["matches"][0]["unlocked"], true);
        assert_eq!(by_ids["matches"][1]["id"], 6246);
        assert_eq!(by_ids["matches"][1]["name"], "Winter's Presence");
        assert_eq!(by_ids["matches"][1]["unlocked"], false);

        // 2. Comma/space-only query returns empty matches + hint without falling through to item search
        let commas_only = client
            .check_unlocks("tok-skins", "skins", Some(", ,"), false)
            .await
            .unwrap();
        assert!(commas_only["matches"].as_array().unwrap().is_empty());
        assert!(commas_only.get("hint").is_some());

        // 3. >200 unique numeric skin IDs signals truncation cleanly
        let many_ids: String = (1..=205).map(|i| i.to_string()).collect::<Vec<_>>().join(",");
        let trunc = client
            .check_unlocks("tok-skins", "skins", Some(&many_ids), false)
            .await
            .unwrap();
        assert_eq!(trunc["matches"].as_array().unwrap().len(), 200);
        assert_eq!(trunc["truncated"], true);
        assert_eq!(trunc["total_requested_ids"], 205);

        // 4. Name substring via item_cache top-level `default_skin`
        let by_default_skin = client
            .check_unlocks("tok-skins", "skins", Some("rime-rimmed"), false)
            .await
            .unwrap();
        assert_eq!(by_default_skin["matches"].as_array().unwrap().len(), 1);
        assert_eq!(by_default_skin["matches"][0]["id"], 6245);
        assert_eq!(by_default_skin["matches"][0]["unlocked"], true);

        // 5. Name substring via item_cache Transmutation `details.skins`
        let by_transmute = client
            .check_unlocks("tok-skins", "skins", Some("winter's presence"), false)
            .await
            .unwrap();
        assert_eq!(by_transmute["matches"].as_array().unwrap().len(), 2);
        assert_eq!(by_transmute["matches"][0]["id"], 6577);
        assert_eq!(by_transmute["matches"][0]["unlocked"], true);
        assert_eq!(by_transmute["matches"][1]["id"], 6583);
        assert_eq!(by_transmute["matches"][1]["unlocked"], false);

        // 6. Name substring miss returns helpful hint
        let miss = client
            .check_unlocks("tok-skins", "skins", Some("nonexistent-skin"), false)
            .await
            .unwrap();
        assert!(miss["matches"].as_array().unwrap().is_empty());
        assert!(miss["hint"].as_str().unwrap().contains("numeric skin IDs"));
    }

    #[test]
    fn test_is_mastery_insight_distinguishes_commune_points_from_metas() {
        let single_insight = AchievementDef {
            id: 3749,
            name: "Crystal Oasis Insight: Sanctum of Nabkha".into(),
            requirement: "Locate and commune with the Crystal Oasis Mastery Insight.".into(),
            tiers: vec![AchievementTier {
                count: 1,
                points: 1,
            }],
            ..Default::default()
        };
        assert!(is_mastery_insight(&single_insight));

        let meta_insights = AchievementDef {
            id: 3800,
            name: "Crystal Oasis Mastery Insights".into(),
            requirement: "Commune with 5 Mastery Insights in Crystal Oasis.".into(),
            tiers: vec![AchievementTier {
                count: 5,
                points: 5,
            }],
            bits: vec![
                AchievementBit {
                    bit_type: "Text".into(),
                    id: None,
                    text: Some("Spot 1".into()),
                },
                AchievementBit {
                    bit_type: "Text".into(),
                    id: None,
                    text: Some("Spot 2".into()),
                },
            ],
            ..Default::default()
        };
        assert!(!is_mastery_insight(&meta_insights));

        let regular_mp = AchievementDef {
            id: 3755,
            name: "Chef of Amnoon".into(),
            requirement: "Help the chef prepare a feast.".into(),
            tiers: vec![AchievementTier {
                count: 1,
                points: 5,
            }],
            ..Default::default()
        };
        assert!(!is_mastery_insight(&regular_mp));
    }

    #[tokio::test]
    async fn test_get_achievement_category_only_mastery_points_filter() {
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::with_mock_responder(cache, |path| match path {
            "/tokeninfo" => Ok(serde_json::json!({
                "id": "tok-mp-cat",
                "name": "Test Key",
                "permissions": ["account", "progression"]
            })),
            "/achievements/categories/172" => Ok(serde_json::json!({
                "id": 172,
                "name": "Crystal Oasis",
                "description": "Explore Crystal Oasis.",
                "order": 1,
                "achievements": [3701, 3702, 3703]
            })),
            "/achievements?ids=3701,3702,3703" => Ok(serde_json::json!([
                {
                    "id": 3701,
                    "name": "Crystal Oasis Insight: Amnoon",
                    "requirement": "Locate and commune with the Mastery Insight.",
                    "tiers": [{"count": 1, "points": 1}],
                    "rewards": [{"type": "Mastery", "id": 301, "region": "Desert"}]
                },
                {
                    "id": 3702,
                    "name": "Regular AP Achievement",
                    "requirement": "Defeat 10 forged.",
                    "tiers": [{"count": 10, "points": 5}],
                    "rewards": []
                },
                {
                    "id": 3703,
                    "name": "Completed MP Achievement",
                    "requirement": "Finish the event.",
                    "tiers": [{"count": 1, "points": 5}],
                    "rewards": [{"type": "Mastery", "id": 302, "region": "Desert"}]
                }
            ])),
            "/account/achievements" => Ok(serde_json::json!([
                {"id": 3703, "current": 1, "max": 1, "done": true}
            ])),
            other => Err(CoreError::ApiError {
                status: 404,
                message: format!("unexpected path: {other}"),
            }),
        })
        .unwrap();

        // Public mode with only_mastery_points=true returns both MP achievements, excluding 3702
        let pub_mp = client
            .get_achievement_category(None, "172", false, true, false, false)
            .await
            .unwrap();
        assert_eq!(pub_mp["only_mastery_points"], true);
        assert_eq!(pub_mp["total_achievements"], 3);
        assert_eq!(pub_mp["returned_achievements"], 2);
        let pub_ids: Vec<u64> = pub_mp["achievements"]
            .as_array()
            .unwrap()
            .iter()
            .map(|a| a["id"].as_u64().unwrap())
            .collect();
        assert_eq!(pub_ids, vec![3701, 3703]);

        // Authenticated with only_incomplete=true + only_mastery_points=true returns only 3701
        let auth_mp = client
            .get_achievement_category(Some("tok-mp-cat"), "172", true, true, false, false)
            .await
            .unwrap();
        assert_eq!(auth_mp["only_incomplete"], true);
        assert_eq!(auth_mp["only_mastery_points"], true);
        assert_eq!(auth_mp["returned_achievements"], 1);
        assert_eq!(auth_mp["achievements"][0]["id"], 3701);
        // Category summary still reflects all 3 achievements in the category
        assert_eq!(auth_mp["summary"]["completed_count"], 1);
        assert_eq!(auth_mp["summary"]["not_started_count"], 2);
    }

    #[tokio::test]
    async fn test_get_mastery_point_sources_filters_sorting_caching_and_degradation() {
        let req_log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let log_clone = req_log.clone();

        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::with_mock_responder(cache, move |path| {
            log_clone.lock().unwrap().push(path.to_string());
            match path {
                "/tokeninfo" => Ok(serde_json::json!({
                    "id": "tok-mp-src",
                    "name": "Test Key",
                    "permissions": ["account", "progression"]
                })),
                "/achievements/groups?ids=all" => Ok(serde_json::json!([
                    {
                        "id": "GRP-POF",
                        "name": "Path of Fire",
                        "order": 1,
                        "categories": [172, 173]
                    },
                    {
                        "id": "GRP-HOT",
                        "name": "Heart of Thorns",
                        "order": 2,
                        "categories": [120]
                    }
                ])),
                "/achievements/categories" => Ok(serde_json::json!([172, 173, 120])),
                "/achievements/categories?ids=172,173,120" => Ok(serde_json::json!([
                    {
                        "id": 172,
                        "name": "Crystal Oasis",
                        "order": 1,
                        "achievements": [4001, 4002, 4003, 4004, 4005, 4006, 4099]
                    },
                    {
                        "id": 173,
                        "name": "Desert Highlands",
                        "order": 2,
                        "achievements": [4010]
                    },
                    {
                        "id": 120,
                        "name": "Verdant Brink",
                        "order": 1,
                        "achievements": [5001]
                    }
                ])),
                p if p.starts_with("/achievements?ids=") => {
                    let all_defs = serde_json::json!([
                        {
                            "id": 4001,
                            "name": "Crystal Oasis Insight: Sanctum of Nabkha",
                            "requirement": "Locate and commune with the Crystal Oasis Mastery Insight.",
                            "tiers": [{"count": 1, "points": 1}],
                            "rewards": [{"type": "Mastery", "id": 301, "region": "Desert"}]
                        },
                        {
                            "id": 4002,
                            "name": "Already Done via Achievements",
                            "requirement": "Finish the Amnoon race.",
                            "tiers": [{"count": 1, "points": 3}],
                            "rewards": [{"type": "Mastery", "id": 302, "region": "Desert"}]
                        },
                        {
                            "id": 4003,
                            "name": "Nearly Done Collection",
                            "requirement": "Collect 5 desert relics.",
                            "type": "ItemSet",
                            "tiers": [{"count": 5, "points": 5}],
                            "bits": [
                                {"type": "Text", "text": "Relic 1"},
                                {"type": "Text", "text": "Relic 2"},
                                {"type": "Text", "text": "Relic 3"},
                                {"type": "Text", "text": "Relic 4"},
                                {"type": "Text", "text": "Relic 5"}
                            ],
                            "rewards": [{"type": "Mastery", "id": 303, "region": "Desert"}]
                        },
                        {
                            "id": 4004,
                            "name": "Locked Behind Prereq",
                            "requirement": "Defeat the hidden boss.",
                            "prerequisites": [4099],
                            "tiers": [{"count": 1, "points": 5}],
                            "rewards": [{"type": "Mastery", "id": 304, "region": "Desert"}]
                        },
                        {
                            "id": 4005,
                            "name": "Unstarted Story Point",
                            "requirement": "Complete the mission.",
                            "tiers": [{"count": 1, "points": 5}],
                            "rewards": [{"type": "Mastery", "id": 305, "region": "Desert"}]
                        },
                        {
                            "id": 4006,
                            "name": "Earned via Unlocked MP Cross-Check",
                            "requirement": "Old migrated MP.",
                            "tiers": [{"count": 1, "points": 1}],
                            "rewards": [{"type": "Mastery", "id": 306, "region": "Desert"}]
                        },
                        {
                            "id": 4099,
                            "name": "Prerequisite Achievement",
                            "requirement": "Do the intro quest.",
                            "tiers": [{"count": 1, "points": 1}],
                            "rewards": []
                        },
                        {
                            "id": 4010,
                            "name": "Desert Highlands Insight: Brightwater Inlet",
                            "requirement": "Locate and commune with the Desert Highlands Mastery Insight.",
                            "tiers": [{"count": 1, "points": 1}],
                            "rewards": [{"type": "Mastery", "id": 310, "region": "Desert"}]
                        },
                        {
                            "id": 5001,
                            "name": "Verdant Brink Insight: Canopy",
                            "requirement": "Locate and commune with the Verdant Brink Mastery Insight.",
                            "tiers": [{"count": 1, "points": 1}],
                            "rewards": [{"type": "Mastery", "id": 101, "region": "Maguuma"}]
                        }
                    ]);
                    let ids: HashSet<u64> = p
                        .trim_start_matches("/achievements?ids=")
                        .split(',')
                        .filter_map(|s| s.parse::<u64>().ok())
                        .collect();
                    let filtered: Vec<serde_json::Value> = all_defs
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter(|d| ids.contains(&d["id"].as_u64().unwrap()))
                        .cloned()
                        .collect();
                    Ok(serde_json::Value::Array(filtered))
                }
                "/account/achievements" => Ok(serde_json::json!([
                    {"id": 4002, "current": 1, "max": 1, "done": true},
                    {"id": 4003, "current": 4, "max": 5, "done": false, "bits": [0, 1, 2, 3]}
                ])),
                "/account/mastery/points" => Ok(serde_json::json!({
                    "totals": [
                        {"region": "Desert", "spent": 10, "earned": 25},
                        {"region": "Maguuma", "spent": 50, "earned": 60}
                    ],
                    "unlocked": [302, 306]
                })),
                other => Err(CoreError::ApiError {
                    status: 404,
                    message: format!("unexpected path: {other}"),
                }),
            }
        })
        .unwrap();

        // 1. Authenticated query by expansion alias "Path of Fire", only_incomplete=true
        let pof = client
            .get_mastery_point_sources(
                Some("tok-mp-src"),
                "Path of Fire",
                true,
                None,
                None,
                false,
                false,
            )
            .await
            .unwrap();

        assert_eq!(pof["matched_regions"], serde_json::json!(["Desert"]));
        assert_eq!(pof["only_incomplete"], true);
        assert_eq!(pof["account_progress_included"], true);
        assert_eq!(pof["mastery_point_balances"][0]["region"], "Desert");
        assert_eq!(pof["mastery_point_balances"][0]["available"], 15);

        // Total 7 Desert MP achievements: 2 earned (4002 via done, 4006 via unlocked MP ID 306), 5 remaining
        assert_eq!(pof["summary"]["total_sources"], 7);
        assert_eq!(pof["summary"]["completed_count"], 2);
        assert_eq!(pof["summary"]["remaining_count"], 5);
        assert_eq!(pof["summary"]["remaining_insights_count"], 2);
        assert_eq!(pof["summary"]["in_progress_count"], 1);
        assert_eq!(pof["summary"]["not_started_count"], 4);
        assert_eq!(pof["summary"]["returned_count"], 5);

        // Verify actionable sorting:
        // Insights first (4001 Crystal Oasis, 4010 Desert Highlands),
        // then in-progress (4003 at 80%),
        // then unstarted with prereqs met (4005),
        // then locked behind unmet prereq (4004)
        let ordered_ids: Vec<u64> = pof["sources"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["id"].as_u64().unwrap())
            .collect();
        assert_eq!(ordered_ids, vec![4001, 4010, 4003, 4005, 4004]);
        assert_eq!(pof["sources"][0]["is_insight"], true);
        assert_eq!(pof["sources"][0]["category"], "Crystal Oasis");
        assert_eq!(pof["sources"][0]["group"], "Path of Fire");
        assert_eq!(pof["sources"][2]["progress_pct"], 80.0);
        assert_eq!(pof["sources"][2]["prerequisites_met"], true);
        assert!(pof["sources"][2].get("bits").is_none()); // include_bits=false
        assert_eq!(pof["sources"][4]["prerequisites_met"], false);
        assert_eq!(
            pof["sources"][4]["prerequisites"][0]["name"],
            "Prerequisite Achievement"
        );

        // 2. source_type="insights" + query="Desert Highlands" + include_bits=true on collection
        let insights_only = client
            .get_mastery_point_sources(
                Some("tok-mp-src"),
                "Desert",
                true,
                Some("insights"),
                Some("Desert Highlands"),
                false,
                false,
            )
            .await
            .unwrap();
        assert_eq!(insights_only["summary"]["returned_count"], 1);
        assert_eq!(insights_only["sources"][0]["id"], 4010);

        let with_bits = client
            .get_mastery_point_sources(
                Some("tok-mp-src"),
                "Desert",
                true,
                Some("achievements"),
                Some("Nearly Done"),
                true,
                false,
            )
            .await
            .unwrap();
        assert_eq!(with_bits["sources"].as_array().unwrap().len(), 1);
        assert_eq!(with_bits["sources"][0]["bits"].as_array().unwrap().len(), 5);
        assert_eq!(with_bits["sources"][0]["bits"][4]["done"], false);

        // 3. Cache hit check: querying Maguuma (even with force_refresh=true) must NOT rebuild
        // the static mastery index or re-fetch /achievements?ids=... for indexed IDs
        let ach_fetches_before = req_log
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p.starts_with("/achievements?ids="))
            .count();
        let hot = client
            .get_mastery_point_sources(
                Some("tok-mp-src"),
                "HoT",
                true,
                None,
                None,
                false,
                true,
            )
            .await
            .unwrap();
        assert_eq!(hot["matched_regions"], serde_json::json!(["Maguuma"]));
        assert_eq!(hot["sources"][0]["id"], 5001);
        let ach_fetches_after = req_log
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p.starts_with("/achievements?ids="))
            .count();
        assert_eq!(
            ach_fetches_before, ach_fetches_after,
            "Static mastery index & cached mastery defs should not be refetched on warm cache or force_refresh"
        );

        // 4. Public mode (no API key) works and returns all sources with explanatory note
        let public = client
            .get_mastery_point_sources(None, "Desert", true, None, None, false, false)
            .await
            .unwrap();
        assert_eq!(public["account_progress_included"], false);
        assert_eq!(public["only_incomplete"], false);
        assert!(
            public["only_incomplete_note"]
                .as_str()
                .unwrap()
                .contains("progression")
        );
        assert_eq!(public["sources"].as_array().unwrap().len(), 7);

        // 5. Validation errors: empty region, unknown region (lists available), invalid source_type
        assert!(
            client
                .get_mastery_point_sources(None, "   ", true, None, None, false, false)
                .await
                .is_err()
        );
        let unknown_err = client
            .get_mastery_point_sources(None, "Atlantis", true, None, None, false, false)
            .await
            .unwrap_err()
            .to_string();
        assert!(unknown_err.contains("Desert"));
        assert!(unknown_err.contains("Maguuma"));

        let bad_type = client
            .get_mastery_point_sources(None, "Desert", true, Some("quests"), None, false, false)
            .await
            .unwrap_err()
            .to_string();
        assert!(bad_type.contains("Unsupported source_type"));
    }

    #[tokio::test]
    async fn test_get_mastery_point_sources_scope_fallback_points_error_bit_cap_and_tiny_progress() {
        let req_log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let log_clone = req_log.clone();

        // 1. Missing 'progression' scope degrades gracefully to public sources + note
        let cache1 = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client_no_scope = Gw2Client::with_mock_responder(cache1, |path| match path {
            "/tokeninfo" => Ok(serde_json::json!({
                "id": "tok-no-prog",
                "name": "Account Only",
                "permissions": ["account"]
            })),
            "/achievements/groups?ids=all" => Ok(serde_json::json!([
                {"id": "G1", "name": "Path of Fire", "order": 1, "categories": [172]}
            ])),
            "/achievements/categories" => Ok(serde_json::json!([172])),
            "/achievements/categories?ids=172" => Ok(serde_json::json!([
                {"id": 172, "name": "Crystal Oasis", "order": 1, "achievements": [6001]}
            ])),
            "/achievements?ids=6001" => Ok(serde_json::json!([
                {
                    "id": 6001,
                    "name": "Crystal Oasis Insight: Amnoon",
                    "requirement": "Locate and commune with the Mastery Insight.",
                    "tiers": [{"count": 1, "points": 1}],
                    "rewards": [{"type": "Mastery", "id": 601, "region": "Desert"}]
                }
            ])),
            other => Err(CoreError::ApiError {
                status: 404,
                message: format!("unexpected path: {other}"),
            }),
        })
        .unwrap();

        let degraded = client_no_scope
            .get_mastery_point_sources(Some("tok-no-prog"), "Desert", true, None, None, false, false)
            .await
            .unwrap();
        assert_eq!(degraded["account_progress_included"], false);
        assert_eq!(degraded["only_incomplete"], false);
        assert!(
            degraded["account_progress_note"]
                .as_str()
                .unwrap()
                .contains("progression")
        );
        assert_eq!(degraded["sources"].as_array().unwrap().len(), 1);

        // 2. /account/mastery/points fails while /account/achievements succeeds;
        //    tiny progress (1/5000, rounding to 0.0%) still sorts ahead of unstarted;
        //    and >MAX_CATEGORY_EXPANDED_BITS omits bit expansion without fetching /items?ids=...
        let cache2 = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client_partial = Gw2Client::with_mock_responder(cache2, move |path| {
            log_clone.lock().unwrap().push(path.to_string());
            match path {
                "/tokeninfo" => Ok(serde_json::json!({
                    "id": "tok-partial",
                    "name": "Progression Key",
                    "permissions": ["account", "progression"]
                })),
                "/achievements/groups?ids=all" => Ok(serde_json::json!([
                    {"id": "G1", "name": "Path of Fire", "order": 1, "categories": [172]}
                ])),
                "/achievements/categories" => Ok(serde_json::json!([172])),
                "/achievements/categories?ids=172" => Ok(serde_json::json!([
                    {"id": 172, "name": "Crystal Oasis", "order": 1, "achievements": [6010, 6011]}
                ])),
                p if p.starts_with("/achievements?ids=") => {
                    let huge_bits: Vec<serde_json::Value> = (1..=501)
                        .map(|i| serde_json::json!({"type": "Item", "id": 90000 + i}))
                        .collect();
                    let all_defs = serde_json::json!([
                        {
                            "id": 6010,
                            "name": "Unstarted Giant Collection",
                            "requirement": "Collect 501 items.",
                            "type": "ItemSet",
                            "tiers": [{"count": 501, "points": 5}],
                            "bits": huge_bits,
                            "rewards": [{"type": "Mastery", "id": 610, "region": "Desert"}]
                        },
                        {
                            "id": 6011,
                            "name": "Long Grind Started",
                            "requirement": "Defeat 5000 foes.",
                            "tiers": [{"count": 5000, "points": 5}],
                            "rewards": [{"type": "Mastery", "id": 611, "region": "Desert"}]
                        }
                    ]);
                    let ids: HashSet<u64> = p
                        .trim_start_matches("/achievements?ids=")
                        .split(',')
                        .filter_map(|s| s.parse::<u64>().ok())
                        .collect();
                    let filtered: Vec<serde_json::Value> = all_defs
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter(|d| ids.contains(&d["id"].as_u64().unwrap()))
                        .cloned()
                        .collect();
                    Ok(serde_json::Value::Array(filtered))
                }
                "/account/achievements" => Ok(serde_json::json!([
                    {"id": 6011, "current": 1, "max": 5000, "done": false}
                ])),
                "/account/mastery/points" => Err(CoreError::ApiError {
                    status: 503,
                    message: "upstream unavailable".into(),
                }),
                other => Err(CoreError::ApiError {
                    status: 404,
                    message: format!("unexpected path: {other}"),
                }),
            }
        })
        .unwrap();

        let partial = client_partial
            .get_mastery_point_sources(Some("tok-partial"), "Desert", true, None, None, true, false)
            .await
            .unwrap();
        assert_eq!(partial["account_progress_included"], true);
        assert!(partial.get("mastery_point_balances").is_none());
        assert!(
            partial["mastery_points_note"]
                .as_str()
                .unwrap()
                .contains("503")
        );
        assert!(
            partial["bits_omitted_reason"]
                .as_str()
                .unwrap()
                .contains("501")
        );
        assert!(
            !req_log
                .lock()
                .unwrap()
                .iter()
                .any(|p| p.starts_with("/items?ids=")),
            "Should not fetch item bits when MAX_CATEGORY_EXPANDED_BITS is exceeded"
        );
        // 6011 (1/5000 -> progress_pct 0.0 but is_in_progress=true) MUST sort ahead of unstarted 6010
        assert_eq!(partial["summary"]["in_progress_count"], 1);
        assert_eq!(partial["summary"]["not_started_count"], 1);
        assert_eq!(partial["sources"][0]["id"], 6011);
        assert_eq!(partial["sources"][1]["id"], 6010);
        assert!(partial["sources"][1].get("bits").is_none());
    }

    #[tokio::test]
    async fn test_check_unlocks_novelties_query_slot_caching_and_truncation() {
        let req_log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let log_clone = req_log.clone();

        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client = Gw2Client::with_mock_responder(cache, move |path| {
            log_clone.lock().unwrap().push(path.to_string());
            match path {
                "/tokeninfo" => Ok(serde_json::json!({
                    "id": "tok-novelties",
                    "name": "novelties-key",
                    "permissions": ["account", "unlocks"]
                })),
                "/account/novelties" => Ok(serde_json::json!([2, 218, 999])),
                "/novelties?ids=all" => {
                    let mut defs = vec![
                        serde_json::json!({
                            "id": 2,
                            "name": "Flute",
                            "description": "<c=@abilitytype>Musical Instrument.</c> Equip an instrument and play a tune.",
                            "icon": "https://render.guildwars2.com/file/example.png",
                            "slot": "Music",
                            "unlock_item": [43526]
                        }),
                        serde_json::json!({
                            "id": 86,
                            "name": "Endless Choya Dance Tonic",
                            "description": "<c=@abilitytype>Tonic.</c> Transform into another shape.",
                            "icon": "https://render.guildwars2.com/file/example2.png",
                            "slot": "Tonic",
                            "unlock_item": [87664]
                        }),
                        serde_json::json!({
                            "id": 218,
                            "name": "Endless Choya Piñata Tonic",
                            "description": "<c=@abilitytype>Tonic.</c> Transform into another shape.",
                            "icon": "https://render.guildwars2.com/file/example3.png",
                            "slot": "Tonic",
                            "unlock_item": [85244]
                        }),
                        serde_json::json!({
                            "id": 999,
                            "name": "Mystery Legacy Toy",
                            "description": "Edge case novelty without slot or unlock_item.",
                            "slot": null
                        }),
                    ];
                    // Add 205 Chair novelties to verify >200 match truncation for novelties.
                    for i in 1000..1205 {
                        defs.push(serde_json::json!({
                            "id": i,
                            "name": format!("Test Seat {i}"),
                            "slot": "Chair",
                            "unlock_item": [i + 50000]
                        }));
                    }
                    Ok(serde_json::Value::Array(defs))
                }
                other => Err(CoreError::ApiError {
                    status: 404,
                    message: format!("unexpected path: {other}"),
                }),
            }
        })
        .unwrap();

        // 1. No query: returns only unlocked novelties with slot and unlock_item_ids
        let unlocked_only = client
            .check_unlocks("tok-novelties", "novelties", None, false)
            .await
            .unwrap();
        assert_eq!(unlocked_only["category"], "novelties");
        assert_eq!(unlocked_only["total_unlocked"], 3);
        let matches = unlocked_only["matches"].as_array().unwrap();
        assert_eq!(matches.len(), 3);
        assert_eq!(matches[0]["id"], 2);
        assert_eq!(matches[0]["name"], "Flute");
        assert_eq!(matches[0]["unlocked"], true);
        assert_eq!(matches[0]["slot"], "Music");
        assert_eq!(matches[0]["unlock_item_ids"], serde_json::json!([43526]));
        assert_eq!(matches[1]["id"], 218);
        assert_eq!(matches[1]["name"], "Endless Choya Piñata Tonic");
        assert_eq!(matches[1]["unlocked"], true);
        assert_eq!(matches[1]["slot"], "Tonic");
        assert_eq!(matches[1]["unlock_item_ids"], serde_json::json!([85244]));
        // Edge-case entry omits null slot and empty unlock_item_ids
        assert_eq!(matches[2]["id"], 999);
        assert!(matches[2].get("slot").is_none());
        assert!(matches[2].get("unlock_item_ids").is_none());
        assert!(unlocked_only.get("truncated").is_none());

        // 2. Query by name substring (returns both locked and unlocked)
        let by_name = client
            .check_unlocks("tok-novelties", "Novelties", Some("choya"), false)
            .await
            .unwrap();
        let choya = by_name["matches"].as_array().unwrap();
        assert_eq!(choya.len(), 2);
        assert_eq!(choya[0]["id"], 86);
        assert_eq!(choya[0]["unlocked"], false);
        assert_eq!(choya[0]["slot"], "Tonic");
        assert_eq!(choya[0]["unlock_item_ids"], serde_json::json!([87664]));
        assert_eq!(choya[1]["id"], 218);
        assert_eq!(choya[1]["unlocked"], true);

        // 3. Query by exact case-insensitive slot ("music" matches "Flute")
        let by_slot = client
            .check_unlocks("tok-novelties", "novelties", Some("music"), false)
            .await
            .unwrap();
        let music = by_slot["matches"].as_array().unwrap();
        assert_eq!(music.len(), 1);
        assert_eq!(music[0]["id"], 2);
        assert_eq!(music[0]["name"], "Flute");

        // 4. Partial slot substring ("ic") must NOT match "Music" slot (Flute has no "ic" in name)
        let partial_slot = client
            .check_unlocks("tok-novelties", "novelties", Some("ic"), false)
            .await
            .unwrap();
        let ic_ids: Vec<u64> = partial_slot["matches"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["id"].as_u64().unwrap())
            .collect();
        assert!(
            !ic_ids.contains(&2),
            "Flute should not match partial slot substring 'ic'"
        );
        assert!(ic_ids.contains(&86)); // "Tonic" in name
        assert!(ic_ids.contains(&218)); // "Tonic" in name

        // 5. Truncation when >200 novelties match a slot query
        let chairs = client
            .check_unlocks("tok-novelties", "novelties", Some("chair"), false)
            .await
            .unwrap();
        assert_eq!(chairs["matches"].as_array().unwrap().len(), 200);
        assert_eq!(chairs["truncated"], true);
        assert_eq!(chairs["total_matches"], 205);

        // 6. Caching: /account/novelties and /novelties?ids=all were each fetched once so far
        {
            let log = req_log.lock().unwrap();
            assert_eq!(
                log.iter().filter(|p| p.as_str() == "/account/novelties").count(),
                1
            );
            assert_eq!(
                log.iter().filter(|p| p.as_str() == "/novelties?ids=all").count(),
                1
            );
        }

        // 7. force_refresh re-fetches /account/novelties but keeps static /novelties?ids=all cached
        let _ = client
            .check_unlocks("tok-novelties", "novelties", Some("flute"), true)
            .await
            .unwrap();
        {
            let log = req_log.lock().unwrap();
            assert_eq!(
                log.iter().filter(|p| p.as_str() == "/account/novelties").count(),
                2
            );
            assert_eq!(
                log.iter().filter(|p| p.as_str() == "/novelties?ids=all").count(),
                1
            );
        }

        // 8. Unsupported category error message advertises novelties
        let err = client
            .check_unlocks("tok-novelties", "unknown_cat", None, false)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("novelties"),
            "Expected error message to list novelties: {err}"
        );

        // 9. Permission check enforces `unlocks` scope
        let cache2 = CacheStore::connect("sqlite::memory:").await.unwrap();
        let client_no_scope = Gw2Client::with_mock_responder(cache2, |path| match path {
            "/tokeninfo" => Ok(serde_json::json!({
                "id": "tok-no-unlocks",
                "name": "no-unlocks",
                "permissions": ["account"]
            })),
            other => Err(CoreError::ApiError {
                status: 404,
                message: format!("unexpected path: {other}"),
            }),
        })
        .unwrap();
        let perm_err = client_no_scope
            .check_unlocks("tok-no-unlocks", "novelties", None, false)
            .await
            .unwrap_err();
        assert!(matches!(perm_err, CoreError::MissingPermission(ref s) if s == "unlocks"));
    }

    #[tokio::test]
    async fn test_get_gem_exchange_formatting_and_cache() {
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let hits = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let hits_clone = Arc::clone(&hits);

        let client = Gw2Client::with_mock_responder(cache, move |path| {
            hits_clone.lock().unwrap().push(path.to_string());
            match path {
                "/commerce/exchange/coins?quantity=1000000" => Ok(serde_json::json!({
                    "coins_per_gem": 4250,
                    "quantity": 235
                })),
                "/commerce/exchange/gems?quantity=100" => Ok(serde_json::json!({
                    "coins_per_gem": 2900,
                    "quantity": 290_000
                })),
                "/commerce/exchange/coins?quantity=500000" => Ok(serde_json::json!({
                    "coins_per_gem": 4260,
                    "quantity": 117
                })),
                "/commerce/exchange/gems?quantity=400" => Ok(serde_json::json!({
                    "coins_per_gem": 2910,
                    "quantity": 1_164_000
                })),
                "/commerce/exchange/coins?quantity=100" => Err(CoreError::ApiError {
                    status: 400,
                    message: "ErrUnknown".into(),
                }),
                other => Err(CoreError::ApiError {
                    status: 404,
                    message: format!("unexpected path: {other}"),
                }),
            }
        })
        .unwrap();

        // 1. Default snapshot fetches both directions
        let both = client.get_gem_exchange(None, None).await.unwrap();
        assert_eq!(both["coins_to_gems"]["input_coins_copper"], 1_000_000);
        assert_eq!(both["coins_to_gems"]["input_coins_formatted"], "100g 00s 00c");
        assert_eq!(both["coins_to_gems"]["gems_received"], 235);
        assert_eq!(both["coins_to_gems"]["coins_per_gem_copper"], 4250);
        assert_eq!(both["coins_to_gems"]["coins_per_gem_formatted"], "42s 50c");
        assert_eq!(both["coins_to_gems"]["estimated_cost_100_gems_formatted"], "42g 50s 00c");
        assert_eq!(both["coins_to_gems"]["estimated_cost_400_gems_formatted"], "170g 00s 00c");
        assert_eq!(both["coins_to_gems"]["estimated_cost_800_gems_formatted"], "340g 00s 00c");

        assert_eq!(both["gems_to_coins"]["input_gems"], 100);
        assert_eq!(both["gems_to_coins"]["coins_received_copper"], 290_000);
        assert_eq!(both["gems_to_coins"]["coins_received_formatted"], "29g 00s 00c");
        assert_eq!(both["gems_to_coins"]["coins_per_gem_formatted"], "29s 00c");
        assert_eq!(both["gems_to_coins"]["estimated_payout_400_gems_formatted"], "116g 00s 00c");
        assert_eq!(hits.lock().unwrap().len(), 2);

        // 2. Repeated default call hits kv_cache without new API calls
        let cached_both = client.get_gem_exchange(None, None).await.unwrap();
        assert_eq!(cached_both, both);
        assert_eq!(hits.lock().unwrap().len(), 2);

        // 3. Single-direction calls fetch only the requested side
        let coins_only = client.get_gem_exchange(Some(500_000), None).await.unwrap();
        assert!(coins_only.get("coins_to_gems").is_some());
        assert!(coins_only.get("gems_to_coins").is_none());
        assert_eq!(coins_only["coins_to_gems"]["input_coins_formatted"], "50g 00s 00c");
        assert_eq!(coins_only["coins_to_gems"]["gems_received"], 117);

        let gems_only = client.get_gem_exchange(None, Some(400)).await.unwrap();
        assert!(gems_only.get("coins_to_gems").is_none());
        assert!(gems_only.get("gems_to_coins").is_some());
        assert_eq!(gems_only["gems_to_coins"]["input_gems"], 400);
        assert_eq!(gems_only["gems_to_coins"]["coins_received_formatted"], "116g 40s 00c");
        assert_eq!(hits.lock().unwrap().len(), 4);

        // 4. Explicit both-directions call hits cache for previously fetched quantities
        let explicit_both = client
            .get_gem_exchange(Some(500_000), Some(400))
            .await
            .unwrap();
        assert_eq!(explicit_both["coins_to_gems"]["gems_received"], 117);
        assert_eq!(
            explicit_both["gems_to_coins"]["coins_received_copper"],
            1_164_000
        );
        assert_eq!(hits.lock().unwrap().len(), 4);

        // 5. Small coins_copper HTTP 400 surfaces helpful unit hint
        let small_err = client.get_gem_exchange(Some(100), None).await.unwrap_err();
        assert!(small_err.to_string().contains("10,000 copper = 1g"));

        // 6. Zero amounts rejected cleanly before hitting API
        assert!(client.get_gem_exchange(Some(0), None).await.is_err());
        assert!(client.get_gem_exchange(None, Some(0)).await.is_err());
        assert_eq!(hits.lock().unwrap().len(), 5);
    }

    #[tokio::test]
    async fn test_get_tp_listings_depth_capping_cache_and_non_tradable() {
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        cache
            .put_items(&[
                mock_item(19721, "Glob of Ectoplasm"),
                mock_item(99999, "Account Bound Trophy"),
                mock_item(55555, "Low Volume Curio"),
            ])
            .await
            .unwrap();

        let listings_hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = Arc::clone(&listings_hits);

        // Build 60 buy tiers (descending) and 60 sell tiers (ascending)
        let raw_buys: Vec<serde_json::Value> = (0..60u64)
            .map(|i| {
                serde_json::json!({
                    "listings": 2,
                    "unit_price": 3000 - i * 10,
                    "quantity": 100
                })
            })
            .collect();
        let raw_sells: Vec<serde_json::Value> = (0..60u64)
            .map(|i| {
                serde_json::json!({
                    "listings": 3,
                    "unit_price": 4000 + i * 10,
                    "quantity": 50
                })
            })
            .collect();

        let client = Gw2Client::with_mock_responder(cache, move |path| {
            if path == "/commerce/listings?ids=19721,99999" {
                hits_clone.fetch_add(1, Ordering::SeqCst);
                Ok(serde_json::json!([
                    {
                        "id": 19721,
                        "buys": raw_buys,
                        "sells": raw_sells
                    }
                ]))
            } else if path == "/commerce/listings?ids=55555" {
                hits_clone.fetch_add(1, Ordering::SeqCst);
                Ok(serde_json::json!([
                    {
                        "id": 55555,
                        "buys": [],
                        "sells": [
                            {"listings": 1, "unit_price": 5000, "quantity": 1}
                        ]
                    }
                ]))
            } else if path == "/commerce/listings?ids=99999" {
                hits_clone.fetch_add(1, Ordering::SeqCst);
                Err(CoreError::ApiError {
                    status: 404,
                    message: "all ids provided are invalid".into(),
                })
            } else {
                Err(CoreError::ApiError {
                    status: 404,
                    message: format!("unexpected path: {path}"),
                })
            }
        })
        .unwrap();

        // 1. Depth = 3 returns 3 tiers per side, preserving full totals & cumulative qty
        let res = client.get_tp_listings(&[19721, 99999, 19721], 3).await.unwrap();
        assert_eq!(res.len(), 2);
        assert_eq!(listings_hits.load(Ordering::SeqCst), 1);

        let ecto = &res[0];
        assert_eq!(ecto["item_id"], 19721);
        assert_eq!(ecto["name"], "Glob of Ectoplasm");
        assert_eq!(ecto["depth"], 3);
        assert_eq!(ecto["highest_buy_copper"], 3000);
        assert_eq!(ecto["highest_buy"], "30s 00c");
        assert_eq!(ecto["lowest_sell_copper"], 4000);
        assert_eq!(ecto["lowest_sell"], "40s 00c");
        assert_eq!(ecto["spread_copper"], 1000);
        assert_eq!(ecto["spread"], "10s 00c");
        assert_eq!(ecto["flip_profit_after_15pct_tax_copper"], 400);
        assert_eq!(ecto["flip_profit_after_15pct_tax"], "4s 00c");

        assert_eq!(ecto["buys"]["total_tiers"], 60);
        assert_eq!(ecto["buys"]["total_listings"], 120);
        assert_eq!(ecto["buys"]["total_quantity"], 6000);
        assert_eq!(ecto["buys"]["shown_tiers"], 3);
        assert_eq!(ecto["buys"]["truncated"], true);
        let buy_levels = ecto["buys"]["levels"].as_array().unwrap();
        assert_eq!(buy_levels.len(), 3);
        assert_eq!(buy_levels[0]["unit_price_copper"], 3000);
        assert_eq!(buy_levels[0]["cumulative_quantity"], 100);
        assert_eq!(buy_levels[2]["unit_price_copper"], 2980);
        assert_eq!(buy_levels[2]["cumulative_quantity"], 300);

        assert_eq!(ecto["sells"]["total_tiers"], 60);
        assert_eq!(ecto["sells"]["total_listings"], 180);
        assert_eq!(ecto["sells"]["total_quantity"], 3000);
        assert_eq!(ecto["sells"]["shown_tiers"], 3);
        assert_eq!(ecto["sells"]["levels"][2]["cumulative_quantity"], 150);

        // Non-tradable item returned gracefully
        assert_eq!(res[1]["item_id"], 99999);
        assert_eq!(res[1]["tradable"], false);

        // 2. Subsequent call for cached item with larger depth hits cache without API call
        let wider = client.get_tp_listings(&[19721], 12).await.unwrap();
        assert_eq!(listings_hits.load(Ordering::SeqCst), 1);
        assert_eq!(wider[0]["buys"]["shown_tiers"], 12);
        assert_eq!(wider[0]["sells"]["shown_tiers"], 12);

        // 3. Depth 0 falls back to default (10), depth > 50 clamps to MAX_TP_LISTING_DEPTH (50)
        let default_depth = client.get_tp_listings(&[19721], 0).await.unwrap();
        assert_eq!(default_depth[0]["depth"], DEFAULT_TP_LISTING_DEPTH);
        assert_eq!(default_depth[0]["buys"]["shown_tiers"], DEFAULT_TP_LISTING_DEPTH);

        let clamped = client.get_tp_listings(&[19721], 500).await.unwrap();
        assert_eq!(clamped[0]["depth"], MAX_TP_LISTING_DEPTH);
        assert_eq!(clamped[0]["buys"]["shown_tiers"], MAX_TP_LISTING_DEPTH);
        assert_eq!(clamped[0]["buys"]["truncated"], true);

        // 4. One-sided order book (empty buys, non-empty sells) omits buy & spread fields cleanly
        let one_sided = client.get_tp_listings(&[55555], 5).await.unwrap();
        assert_eq!(one_sided.len(), 1);
        assert_eq!(one_sided[0]["lowest_sell_copper"], 5000);
        assert!(one_sided[0].get("highest_buy").is_none());
        assert!(one_sided[0].get("spread").is_none());
        assert_eq!(one_sided[0]["buys"]["total_tiers"], 0);
        assert_eq!(one_sided[0]["buys"]["truncated"], false);
        assert_eq!(listings_hits.load(Ordering::SeqCst), 2);

        // 5. All-404 non-tradable chunk handled cleanly
        let only_untradable = client.get_tp_listings(&[99999], 5).await.unwrap();
        assert_eq!(only_untradable.len(), 1);
        assert_eq!(only_untradable[0]["tradable"], false);
        assert_eq!(listings_hits.load(Ordering::SeqCst), 3);

        // 6. Too many unique items rejected immediately
        let too_many: Vec<u64> = (1..=30).collect();
        assert!(client.get_tp_listings(&too_many, 5).await.is_err());
        assert_eq!(listings_hits.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn test_get_trading_post_activity_history_pagination_scope_and_cache() {
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        cache
            .put_items(&[
                mock_item(19721, "Glob of Ectoplasm"),
                mock_item(19976, "Mystic Coin"),
            ])
            .await
            .unwrap();

        let requests = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let reqs_clone = Arc::clone(&requests);
        let sell_price = Arc::new(AtomicUsize::new(15_000));
        let price_clone = Arc::clone(&sell_price);

        let client = Gw2Client::with_mock_responder(cache, move |path| {
            reqs_clone.lock().unwrap().push(path.to_string());
            match path {
                "/tokeninfo" => Ok(serde_json::json!({
                    "id": "tok-tp",
                    "name": "tp-key",
                    "permissions": ["account", "tradingpost"]
                })),
                "/commerce/transactions/current/buys" => Ok(serde_json::json!([
                    {
                        "id": 1,
                        "item_id": 19721,
                        "price": 3000,
                        "quantity": 10,
                        "created": "2026-12-17T10:00:00+00:00"
                    }
                ])),
                "/commerce/transactions/current/sells" => Ok(serde_json::json!([])),
                "/commerce/delivery" => Ok(serde_json::json!({
                    "coins": 25_000,
                    "items": []
                })),
                "/commerce/transactions/history/buys?page=0&page_size=2" => Ok(serde_json::json!([
                    {
                        "id": 101,
                        "item_id": 19721,
                        "price": 2950,
                        "quantity": 5,
                        "created": "2026-12-15T08:00:00+00:00",
                        "purchased": "2026-12-15T08:05:00+00:00"
                    }
                ])),
                "/commerce/transactions/history/sells?page=0&page_size=2" => {
                    let p = price_clone.load(Ordering::SeqCst) as u64;
                    Ok(serde_json::json!([
                        {
                            "id": 201,
                            "item_id": 19976,
                            "price": p,
                            "quantity": 2,
                            "created": "2026-12-14T12:00:00+00:00",
                            "purchased": "2026-12-14T13:00:00+00:00"
                        }
                    ]))
                }
                "/commerce/transactions/history/buys?page=2&page_size=30" => {
                    Ok(serde_json::json!([
                        {
                            "id": 102,
                            "item_id": 19721,
                            "price": 2800,
                            "quantity": 1,
                            "created": "2026-12-01T08:00:00+00:00",
                            "purchased": "2026-12-01T09:00:00+00:00"
                        }
                    ]))
                }
                "/commerce/transactions/history/sells?page=2&page_size=30" => {
                    Err(CoreError::ApiError {
                        status: 400,
                        message: "page out of range. Use page values 0 - 1.".into(),
                    })
                }
                "/commerce/transactions/history/buys?page=0&page_size=1"
                | "/commerce/transactions/history/sells?page=0&page_size=1"
                | "/commerce/transactions/history/buys?page=0&page_size=200"
                | "/commerce/transactions/history/sells?page=0&page_size=200" => {
                    Ok(serde_json::json!([]))
                }
                other => Err(CoreError::ApiError {
                    status: 404,
                    message: format!("unexpected path: {other}"),
                }),
            }
        })
        .unwrap();

        let count_req = |target: &str| {
            requests
                .lock()
                .unwrap()
                .iter()
                .filter(|p| p.as_str() == target)
                .count()
        };

        // 1. Default call does NOT fetch history and omits history fields
        let default_res = client
            .get_trading_post_activity("key-tp", false, None, None, false)
            .await
            .unwrap();
        assert!(default_res.get("history_buys").is_none());
        assert!(default_res.get("history_sells").is_none());
        assert!(default_res.get("history_page").is_none());
        assert_eq!(count_req("/commerce/transactions/history/buys?page=0&page_size=2"), 0);

        // 2. Opt-in history with limit=2, page=0 fetches & caches history with purchased timestamps
        let hist1 = client
            .get_trading_post_activity("key-tp", true, Some(2), Some(0), false)
            .await
            .unwrap();
        assert_eq!(hist1["history_page"], 0);
        assert_eq!(hist1["history_limit"], 2);
        assert_eq!(hist1["history_buys"][0]["name"], "Glob of Ectoplasm");
        assert_eq!(hist1["history_buys"][0]["unit_price"], "29s 50c");
        assert_eq!(hist1["history_buys"][0]["unit_price_copper"], 2950);
        assert_eq!(hist1["history_buys"][0]["total_value"], "1g 47s 50c");
        assert_eq!(hist1["history_buys"][0]["total_value_copper"], 14_750);
        assert_eq!(
            hist1["history_buys"][0]["purchased"],
            "2026-12-15T08:05:00+00:00"
        );
        assert_eq!(hist1["history_sells"][0]["name"], "Mystic Coin");
        assert_eq!(hist1["history_sells"][0]["unit_price_copper"], 15_000);
        assert_eq!(count_req("/commerce/transactions/history/sells?page=0&page_size=2"), 1);

        // 3. Cached hit when force_refresh is false, refreshed when force_refresh is true
        sell_price.store(18_000, Ordering::SeqCst);
        let hist2 = client
            .get_trading_post_activity("key-tp", true, Some(2), Some(0), false)
            .await
            .unwrap();
        assert_eq!(hist2["history_sells"][0]["unit_price_copper"], 15_000);
        assert_eq!(count_req("/commerce/transactions/history/sells?page=0&page_size=2"), 1);

        let hist3 = client
            .get_trading_post_activity("key-tp", true, Some(2), Some(0), true)
            .await
            .unwrap();
        assert_eq!(hist3["history_sells"][0]["unit_price_copper"], 18_000);
        assert_eq!(count_req("/commerce/transactions/history/sells?page=0&page_size=2"), 2);

        // 4. Passing history_page auto-enables history and gracefully handles one-sided page-out-of-range 400
        let page2 = client
            .get_trading_post_activity("key-tp", false, None, Some(2), false)
            .await
            .unwrap();
        assert_eq!(page2["history_page"], 2);
        assert_eq!(page2["history_buys"].as_array().unwrap().len(), 1);
        assert!(page2["history_sells"].as_array().unwrap().is_empty());

        // 5. Clamping history_limit (0 -> 1, 500 -> 200)
        let min_lim = client
            .get_trading_post_activity("key-tp", true, Some(0), None, false)
            .await
            .unwrap();
        assert_eq!(min_lim["history_limit"], 1);
        let max_lim = client
            .get_trading_post_activity("key-tp", true, Some(500), None, false)
            .await
            .unwrap();
        assert_eq!(max_lim["history_limit"], MAX_TP_HISTORY_LIMIT);

        // 6. Missing tradingpost scope fails cleanly before calling commerce endpoints
        let no_scope_cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let no_scope_client = Gw2Client::with_mock_responder(no_scope_cache, |path| match path {
            "/tokeninfo" => Ok(serde_json::json!({
                "id": "tok-no-tp",
                "name": "limited-key",
                "permissions": ["account", "wallet"]
            })),
            other => panic!("unexpected API call without tradingpost scope: {other}"),
        })
        .unwrap();
        let err = no_scope_client
            .get_trading_post_activity("key-no-tp", true, None, None, false)
            .await
            .unwrap_err();
        assert!(matches!(err, CoreError::MissingPermission(ref p) if p == "tradingpost"));
    }
}
