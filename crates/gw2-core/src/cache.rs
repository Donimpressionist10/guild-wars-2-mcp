use chrono::Utc;
use serde::{Serialize, de::DeserializeOwned};
use sqlx::{Row, SqlitePool, sqlite::SqlitePoolOptions};
use std::collections::{HashMap, HashSet};
use std::path::Path;

use crate::error::Result;
use crate::gw2::ItemInfo;

#[derive(Clone)]
pub struct CacheStore {
    pool: SqlitePool,
}

impl CacheStore {
    pub async fn connect(database_url: &str) -> Result<Self> {
        if let Some(path_str) = database_url
            .strip_prefix("sqlite://")
            .and_then(|s| s.split('?').next())
            && !path_str.is_empty()
            && path_str != ":memory:"
            && let Some(parent) = Path::new(path_str).parent()
            && !parent.as_os_str().is_empty()
        {
            let _ = std::fs::create_dir_all(parent);
        }

        let pool = SqlitePoolOptions::new()
            .max_connections(5)
            .connect(database_url)
            .await?;

        let store = Self { pool };
        store.init_schema().await?;
        let _ = store.purge_expired().await;
        Ok(store)
    }

    pub fn from_pool(pool: SqlitePool) -> Self {
        Self { pool }
    }

    pub async fn init_schema(&self) -> Result<()> {
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS kv_cache (
                namespace TEXT NOT NULL,
                cache_key TEXT NOT NULL,
                value TEXT NOT NULL,
                expires_at INTEGER NOT NULL,
                PRIMARY KEY (namespace, cache_key)
            );
            "#,
        )
        .execute(&self.pool)
        .await?;

        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS item_cache (
                id INTEGER PRIMARY KEY,
                name TEXT NOT NULL,
                item_type TEXT NOT NULL DEFAULT '',
                rarity TEXT NOT NULL DEFAULT '',
                level INTEGER NOT NULL DEFAULT 0,
                json TEXT NOT NULL,
                updated_at INTEGER NOT NULL
            );
            "#,
        )
        .execute(&self.pool)
        .await?;

        sqlx::query(
            r#"
            CREATE INDEX IF NOT EXISTS idx_item_cache_name_lower
            ON item_cache (LOWER(name));
            "#,
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn get_json<T: DeserializeOwned>(
        &self,
        namespace: &str,
        key: &str,
    ) -> Result<Option<T>> {
        let now = Utc::now().timestamp();
        let row = sqlx::query(
            "SELECT value FROM kv_cache WHERE namespace = ? AND cache_key = ? AND expires_at > ?",
        )
        .bind(namespace)
        .bind(key)
        .bind(now)
        .fetch_optional(&self.pool)
        .await?;

        match row {
            Some(r) => {
                let raw: String = r.try_get("value")?;
                match serde_json::from_str::<T>(&raw) {
                    Ok(val) => Ok(Some(val)),
                    Err(_) => Ok(None),
                }
            }
            None => Ok(None),
        }
    }

    pub async fn set_json<T: Serialize>(
        &self,
        namespace: &str,
        key: &str,
        value: &T,
        ttl_secs: i64,
    ) -> Result<()> {
        let expires_at = Utc::now().timestamp() + ttl_secs;
        let serialized = serde_json::to_string(value)?;

        sqlx::query(
            r#"
            INSERT INTO kv_cache (namespace, cache_key, value, expires_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(namespace, cache_key) DO UPDATE SET
                value = excluded.value,
                expires_at = excluded.expires_at
            "#,
        )
        .bind(namespace)
        .bind(key)
        .bind(serialized)
        .bind(expires_at)
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn get_json_many<T: DeserializeOwned>(
        &self,
        namespace: &str,
        keys: &[String],
    ) -> Result<HashMap<String, T>> {
        if keys.is_empty() {
            return Ok(HashMap::new());
        }

        let now = Utc::now().timestamp();
        let mut results = HashMap::new();
        for chunk in keys.chunks(200) {
            let placeholders = chunk.iter().map(|_| "?").collect::<Vec<_>>().join(",");
            let sql = format!(
                "SELECT cache_key, value FROM kv_cache WHERE namespace = ? AND expires_at > ? AND cache_key IN ({placeholders})"
            );
            let mut query = sqlx::query(&sql).bind(namespace).bind(now);
            for key in chunk {
                query = query.bind(key);
            }
            let rows = query.fetch_all(&self.pool).await?;
            for row in rows {
                let cache_key: String = row.try_get("cache_key")?;
                let raw: String = row.try_get("value")?;
                if let Ok(val) = serde_json::from_str::<T>(&raw) {
                    results.insert(cache_key, val);
                }
            }
        }
        Ok(results)
    }

    pub async fn set_json_many<T: Serialize>(
        &self,
        namespace: &str,
        entries: &[(String, &T)],
        ttl_secs: i64,
    ) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }

        let expires_at = Utc::now().timestamp() + ttl_secs;
        let mut tx = self.pool.begin().await?;
        for (key, value) in entries {
            let serialized = serde_json::to_string(value)?;
            sqlx::query(
                r#"
                INSERT INTO kv_cache (namespace, cache_key, value, expires_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(namespace, cache_key) DO UPDATE SET
                    value = excluded.value,
                    expires_at = excluded.expires_at
                "#,
            )
            .bind(namespace)
            .bind(key)
            .bind(serialized)
            .bind(expires_at)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn purge_expired(&self) -> Result<u64> {
        let now = Utc::now().timestamp();
        let res = sqlx::query("DELETE FROM kv_cache WHERE expires_at <= ?")
            .bind(now)
            .execute(&self.pool)
            .await?;
        Ok(res.rows_affected())
    }

    pub async fn get_items(&self, ids: &[u64]) -> Result<Vec<ItemInfo>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        let mut results = Vec::new();
        for chunk in ids.chunks(200) {
            let placeholders = chunk.iter().map(|_| "?").collect::<Vec<_>>().join(",");
            let sql = format!("SELECT json FROM item_cache WHERE id IN ({placeholders})");
            let mut query = sqlx::query(&sql);
            for id in chunk {
                query = query.bind(*id as i64);
            }
            let rows = query.fetch_all(&self.pool).await?;
            for row in rows {
                let raw: String = row.try_get("json")?;
                if let Ok(item) = serde_json::from_str::<ItemInfo>(&raw) {
                    results.push(item);
                }
            }
        }
        Ok(results)
    }

    pub async fn put_items(&self, items: &[ItemInfo]) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        let now = Utc::now().timestamp();
        let mut tx = self.pool.begin().await?;
        for item in items {
            let json = serde_json::to_string(item)?;
            sqlx::query(
                r#"
                INSERT INTO item_cache (id, name, item_type, rarity, level, json, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    name = excluded.name,
                    item_type = excluded.item_type,
                    rarity = excluded.rarity,
                    level = excluded.level,
                    json = excluded.json,
                    updated_at = excluded.updated_at
                "#,
            )
            .bind(item.id as i64)
            .bind(&item.name)
            .bind(&item.item_type)
            .bind(&item.rarity)
            .bind(item.level as i64)
            .bind(json)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn get_cached_item_ids(&self) -> Result<HashSet<u64>> {
        let rows = sqlx::query("SELECT id FROM item_cache")
            .fetch_all(&self.pool)
            .await?;

        let mut ids = HashSet::with_capacity(rows.len());
        for row in rows {
            let id: i64 = row.try_get("id")?;
            if id >= 0 {
                ids.insert(id as u64);
            }
        }
        Ok(ids)
    }

    pub async fn count_items(&self) -> Result<u64> {
        let row = sqlx::query("SELECT COUNT(*) AS cnt FROM item_cache")
            .fetch_one(&self.pool)
            .await?;
        let cnt: i64 = row.try_get("cnt")?;
        Ok(cnt.max(0) as u64)
    }

    pub async fn search_items_by_name(&self, query: &str, limit: usize) -> Result<Vec<ItemInfo>> {
        let trimmed = query.trim().to_lowercase();
        if trimmed.is_empty() {
            return Ok(Vec::new());
        }
        let escaped = escape_like(&trimmed);
        let contains_pattern = format!("%{escaped}%");
        let prefix_pattern = format!("{escaped}%");

        let rows = sqlx::query(
            r#"
            SELECT json FROM item_cache
            WHERE LOWER(name) LIKE ? ESCAPE '\'
            ORDER BY
                CASE
                    WHEN LOWER(name) = ? THEN 0
                    WHEN LOWER(name) LIKE ? ESCAPE '\' THEN 1
                    ELSE 2
                END,
                LENGTH(name) ASC,
                id ASC
            LIMIT ?
            "#,
        )
        .bind(&contains_pattern)
        .bind(&trimmed)
        .bind(&prefix_pattern)
        .bind(limit as i64)
        .fetch_all(&self.pool)
        .await?;

        let mut items = Vec::new();
        for row in rows {
            let raw: String = row.try_get("json")?;
            if let Ok(item) = serde_json::from_str::<ItemInfo>(&raw) {
                items.push(item);
            }
        }
        Ok(items)
    }
}

fn escape_like(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '\\' | '%' | '_' => {
                out.push('\\');
                out.push(ch);
            }
            _ => out.push(ch),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_cache_roundtrip() {
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        cache
            .set_json("test", "hello", &serde_json::json!({"a": 1}), 60)
            .await
            .unwrap();
        let val: Option<serde_json::Value> = cache.get_json("test", "hello").await.unwrap();
        assert_eq!(val, Some(serde_json::json!({"a": 1})));

        let item = ItemInfo {
            id: 19721,
            name: "Glob of Ectoplasm".into(),
            description: Some("Used in crafting.".into()),
            item_type: "CraftingMaterial".into(),
            rarity: "Exotic".into(),
            level: 0,
            vendor_value: 20,
            chat_link: Some("[&AgEJTTAA]".into()),
            flags: vec![],
            default_skin: None,
            details: None,
        };
        cache.put_items(std::slice::from_ref(&item)).await.unwrap();
        let found = cache.search_items_by_name("ecto", 5).await.unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].id, 19721);

        let cached_ids = cache.get_cached_item_ids().await.unwrap();
        assert!(cached_ids.contains(&19721));
        assert_eq!(cache.count_items().await.unwrap(), 1);
    }

    #[tokio::test]
    async fn test_search_items_ranking_and_like_escape() {
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let mk = |id: u64, name: &str| ItemInfo {
            id,
            name: name.into(),
            description: None,
            item_type: "CraftingMaterial".into(),
            rarity: "Fine".into(),
            level: 0,
            vendor_value: 0,
            chat_link: None,
            flags: vec![],
            default_skin: None,
            details: None,
        };

        cache
            .put_items(&[
                mk(1, "Super Mystic Coin Box"),
                mk(2, "Mystic Coin Pouch"),
                mk(3, "Mystic Coin"),
                mk(4, "100% Pure Essence"),
                mk(5, "1000 Pure Essence"),
            ])
            .await
            .unwrap();

        let ranked = cache.search_items_by_name("mystic coin", 10).await.unwrap();
        let ids: Vec<u64> = ranked.iter().map(|i| i.id).collect();
        assert_eq!(ids, vec![3, 2, 1]);

        let literal_pct = cache.search_items_by_name("100%", 10).await.unwrap();
        let pct_ids: Vec<u64> = literal_pct.iter().map(|i| i.id).collect();
        assert_eq!(pct_ids, vec![4]);
    }

    #[tokio::test]
    async fn test_purge_expired_removes_only_expired_rows() {
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        cache
            .set_json("account", "expired-past", &serde_json::json!(1), -10)
            .await
            .unwrap();
        cache
            .set_json("account", "expired-now", &serde_json::json!(2), 0)
            .await
            .unwrap();
        cache
            .set_json("account", "fresh", &serde_json::json!(3), 120)
            .await
            .unwrap();

        let removed = cache.purge_expired().await.unwrap();
        assert_eq!(removed, 2);

        let expired: Option<serde_json::Value> =
            cache.get_json("account", "expired-past").await.unwrap();
        assert!(expired.is_none());

        let fresh: Option<serde_json::Value> = cache.get_json("account", "fresh").await.unwrap();
        assert_eq!(fresh, Some(serde_json::json!(3)));
    }

    #[tokio::test]
    async fn test_get_and_set_json_many() {
        let cache = CacheStore::connect("sqlite::memory:").await.unwrap();
        let v1 = serde_json::json!({"id": 1});
        let v2 = serde_json::json!({"id": 2});
        let v3 = serde_json::json!({"id": 3});

        cache
            .set_json_many("ach_def", &[("1".to_string(), &v1), ("2".to_string(), &v2)], 120)
            .await
            .unwrap();
        cache
            .set_json_many("ach_def", &[("3".to_string(), &v3)], -5)
            .await
            .unwrap();

        let keys = vec![
            "1".to_string(),
            "2".to_string(),
            "3".to_string(),
            "missing".to_string(),
        ];
        let found: HashMap<String, serde_json::Value> =
            cache.get_json_many("ach_def", &keys).await.unwrap();
        assert_eq!(found.len(), 2);
        assert_eq!(found.get("1"), Some(&v1));
        assert_eq!(found.get("2"), Some(&v2));
        assert!(!found.contains_key("3"));
        assert!(!found.contains_key("missing"));
    }
}
