use chrono::Utc;
use serde::{Serialize, de::DeserializeOwned};
use sqlx::{Row, SqlitePool, sqlite::SqlitePoolOptions};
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
        {
            if !path_str.is_empty() && path_str != ":memory:" {
                if let Some(parent) = Path::new(path_str).parent() {
                    if !parent.as_os_str().is_empty() {
                        let _ = std::fs::create_dir_all(parent);
                    }
                }
            }
        }

        let pool = SqlitePoolOptions::new()
            .max_connections(5)
            .connect(database_url)
            .await?;

        let store = Self { pool };
        store.init_schema().await?;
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

    pub async fn search_items_by_name(&self, query: &str, limit: usize) -> Result<Vec<ItemInfo>> {
        let pattern = format!("%{}%", query.to_lowercase());
        let rows = sqlx::query(
            r#"
            SELECT json FROM item_cache
            WHERE LOWER(name) LIKE ?
            ORDER BY LENGTH(name) ASC
            LIMIT ?
            "#,
        )
        .bind(pattern)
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
            details: None,
        };
        cache.put_items(&[item.clone()]).await.unwrap();
        let found = cache.search_items_by_name("ecto", 5).await.unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].id, 19721);
    }
}
