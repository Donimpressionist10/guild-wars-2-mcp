use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::time::Duration;

use crate::cache::CacheStore;
use crate::error::{CoreError, Result};
use crate::format::truncate_text;

const WIKI_API_BASE: &str = "https://wiki.guildwars2.com/api.php";
const WIKI_USER_AGENT: &str = "GW2AICompanionMCP/0.1 (personal local Guild Wars 2 assistant)";
const WIKI_CACHE_TTL_SECS: i64 = 6 * 3600; // 6 hours

#[derive(Clone)]
pub struct WikiClient {
    http: Client,
    cache: CacheStore,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WikiSearchResult {
    pub title: String,
    pub snippet: String,
    pub url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WikiPage {
    pub title: String,
    pub url: String,
    pub sections: Vec<String>,
    pub content: String,
}

impl WikiClient {
    pub fn new(cache: CacheStore) -> Result<Self> {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let http = Client::builder()
            .user_agent(WIKI_USER_AGENT)
            .timeout(Duration::from_secs(20))
            .build()?;
        Ok(Self { http, cache })
    }

    pub fn page_url(title: &str) -> String {
        let slug = title.replace(' ', "_");
        format!("https://wiki.guildwars2.com/wiki/{}", urlencoding(&slug))
    }

    /// Full-text search on wiki.guildwars2.com.
    pub async fn search(&self, query: &str, limit: usize) -> Result<Vec<WikiSearchResult>> {
        let limit = limit.clamp(1, 20);
        let cache_key = format!("search:{}:{}", query.to_lowercase(), limit);
        if let Some(cached) = self.cache.get_json::<Vec<WikiSearchResult>>("wiki", &cache_key).await? {
            return Ok(cached);
        }

        let resp = self
            .http
            .get(WIKI_API_BASE)
            .query(&[
                ("action", "query"),
                ("list", "search"),
                ("srsearch", query),
                ("srlimit", &limit.to_string()),
                ("format", "json"),
                ("utf8", "1"),
            ])
            .send()
            .await?;

        if !resp.status().is_success() {
            return Err(CoreError::ApiError {
                status: resp.status().as_u16(),
                message: resp.text().await.unwrap_or_default(),
            });
        }

        let body: serde_json::Value = resp.json().await?;
        let mut results = Vec::new();
        if let Some(arr) = body["query"]["search"].as_array() {
            for entry in arr {
                let title = entry["title"].as_str().unwrap_or_default().to_string();
                let raw_snippet = entry["snippet"].as_str().unwrap_or_default();
                let snippet = strip_html_tags(raw_snippet);
                results.push(WikiSearchResult {
                    url: Self::page_url(&title),
                    title,
                    snippet,
                });
            }
        }

        let _ = self
            .cache
            .set_json("wiki", &cache_key, &results, WIKI_CACHE_TTL_SECS)
            .await;
        Ok(results)
    }

    /// Fetch clean plain-text content for a GW2 Wiki page (optionally focused on a section).
    pub async fn get_page(
        &self,
        title: &str,
        section: Option<&str>,
        max_chars: usize,
    ) -> Result<WikiPage> {
        let max_chars = max_chars.clamp(500, 24_000);
        let cache_key = format!(
            "page:{}:{}",
            title.to_lowercase(),
            section.unwrap_or("").to_lowercase()
        );
        if let Some(cached) = self.cache.get_json::<WikiPage>("wiki", &cache_key).await? {
            return Ok(WikiPage {
                content: truncate_text(&cached.content, max_chars),
                ..cached
            });
        }

        // Fetch plain-text extract with redirects resolved
        let resp = self
            .http
            .get(WIKI_API_BASE)
            .query(&[
                ("action", "query"),
                ("prop", "extracts"),
                ("explaintext", "1"),
                ("redirects", "1"),
                ("titles", title),
                ("format", "json"),
                ("formatversion", "2"),
            ])
            .send()
            .await?;

        if !resp.status().is_success() {
            return Err(CoreError::ApiError {
                status: resp.status().as_u16(),
                message: resp.text().await.unwrap_or_default(),
            });
        }

        let body: serde_json::Value = resp.json().await?;
        let page_obj = body["query"]["pages"]
            .as_array()
            .and_then(|arr| arr.first())
            .ok_or_else(|| CoreError::NotFound(format!("Wiki page '{title}' not found")))?;

        if page_obj["missing"].as_bool().unwrap_or(false) {
            return Err(CoreError::NotFound(format!("Wiki page '{title}' does not exist")));
        }

        let resolved_title = page_obj["title"].as_str().unwrap_or(title).to_string();
        let full_extract = page_obj["extract"].as_str().unwrap_or_default().to_string();

        // Parse headings from MediaWiki plain-text extracts (`== Section ==`)
        let sections = extract_section_titles(&full_extract);

        let selected_content = if let Some(sec_query) = section.filter(|s| !s.trim().is_empty()) {
            extract_section_body(&full_extract, sec_query).unwrap_or_else(|| full_extract.clone())
        } else {
            full_extract
        };

        let page = WikiPage {
            url: Self::page_url(&resolved_title),
            title: resolved_title,
            sections,
            content: selected_content,
        };

        let _ = self
            .cache
            .set_json("wiki", &cache_key, &page, WIKI_CACHE_TTL_SECS)
            .await;

        Ok(WikiPage {
            content: truncate_text(&page.content, max_chars),
            ..page
        })
    }

    /// Resolve GW2 item IDs by item name using Semantic MediaWiki (`Has game id`).
    pub async fn find_item_ids_by_name(&self, query: &str, limit: usize) -> Result<Vec<(u64, String)>> {
        let limit = limit.clamp(1, 20);
        let clean = query.trim();
        if clean.is_empty() {
            return Ok(Vec::new());
        }

        let cache_key = format!("smw_item:{}:{}", clean.to_lowercase(), limit);
        if let Some(cached) = self.cache.get_json::<Vec<(u64, String)>>("wiki", &cache_key).await? {
            return Ok(cached);
        }

        // Escape brackets/pipes in SMW query
        let escaped = clean.replace(['[', ']', '|', '{', '}'], "");
        let smw_query = format!(
            "[[Has item type::+]][[Has game id::+]][[Has canonical name::~*{escaped}*]]|?Has game id|?Has canonical name|limit={limit}"
        );

        let mut pairs = self.run_smw_item_query(&smw_query).await.unwrap_or_default();

        // Fallback: broader query without `Has item type::+` in case of special items/containers
        if pairs.is_empty() {
            let fallback = format!(
                "[[Has game id::+]][[Has canonical name::~*{escaped}*]]|?Has game id|?Has canonical name|limit={limit}"
            );
            pairs = self.run_smw_item_query(&fallback).await.unwrap_or_default();
        }

        // Deduplicate by ID
        let mut seen = HashSet::new();
        pairs.retain(|(id, _)| seen.insert(*id));

        if !pairs.is_empty() {
            let _ = self
                .cache
                .set_json("wiki", &cache_key, &pairs, WIKI_CACHE_TTL_SECS)
                .await;
        }
        Ok(pairs)
    }

    async fn run_smw_item_query(&self, smw_query: &str) -> Result<Vec<(u64, String)>> {
        let resp = self
            .http
            .get(WIKI_API_BASE)
            .query(&[("action", "ask"), ("query", smw_query), ("format", "json")])
            .send()
            .await?;

        if !resp.status().is_success() {
            return Ok(Vec::new());
        }

        let body: serde_json::Value = resp.json().await?;
        let mut out = Vec::new();
        if let Some(results) = body["query"]["results"].as_object() {
            for (page_title, val) in results {
                let name = val["printouts"]["Has canonical name"]
                    .as_array()
                    .and_then(|a| a.first())
                    .and_then(|v| v.as_str())
                    .unwrap_or(page_title)
                    .to_string();

                if let Some(ids) = val["printouts"]["Has game id"].as_array() {
                    for id_val in ids {
                        if let Some(id) = id_val.as_u64() {
                            out.push((id, name.clone()));
                        } else if let Some(s) = id_val.as_str().and_then(|s| s.parse::<u64>().ok()) {
                            out.push((s, name.clone()));
                        }
                    }
                }
            }
        }
        Ok(out)
    }
}

fn strip_html_tags(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut in_tag = false;
    for ch in input.chars() {
        match ch {
            '<' => in_tag = true,
            '>' => in_tag = false,
            _ if !in_tag => out.push(ch),
            _ => {}
        }
    }
    out.replace("&quot;", "\"")
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&#039;", "'")
}

fn extract_section_titles(extract: &str) -> Vec<String> {
    extract
        .lines()
        .filter_map(|line| {
            let trimmed = line.trim();
            if trimmed.starts_with("==") && trimmed.ends_with("==") {
                let inner = trimmed.trim_matches('=').trim();
                if !inner.is_empty() {
                    return Some(inner.to_string());
                }
            }
            None
        })
        .collect()
}

fn extract_section_body(extract: &str, section_query: &str) -> Option<String> {
    let needle = section_query.trim().to_lowercase();
    let lines: Vec<&str> = extract.lines().collect();
    let mut start_idx = None;
    let mut start_level = 0usize;

    for (i, line) in lines.iter().enumerate() {
        let trimmed = line.trim();
        if trimmed.starts_with("==") && trimmed.ends_with("==") {
            let level = trimmed.chars().take_while(|&c| c == '=').count();
            let title = trimmed.trim_matches('=').trim().to_lowercase();
            if title == needle || title.contains(&needle) {
                start_idx = Some(i);
                start_level = level;
                break;
            }
        }
    }

    let start = start_idx?;
    let mut end = lines.len();
    for (i, line) in lines.iter().enumerate().skip(start + 1) {
        let trimmed = line.trim();
        if trimmed.starts_with("==") && trimmed.ends_with("==") {
            let level = trimmed.chars().take_while(|&c| c == '=').count();
            if level <= start_level {
                end = i;
                break;
            }
        }
    }

    Some(lines[start..end].join("\n").trim().to_string())
}

fn urlencoding(s: &str) -> String {
    url::form_urlencoded::byte_serialize(s.as_bytes()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_section_extraction() {
        let doc = "Intro text.\n\n== Acquisition ==\nDrop from bosses.\n=== Vendors ===\nSold by NPC.\n\n== Notes ==\nFun fact.";
        let sections = extract_section_titles(doc);
        assert_eq!(sections, vec!["Acquisition", "Vendors", "Notes"]);

        let acq = extract_section_body(doc, "acquisition").unwrap();
        assert!(acq.contains("Drop from bosses."));
        assert!(acq.contains("Sold by NPC."));
        assert!(!acq.contains("Fun fact."));
    }

    #[test]
    fn test_strip_html() {
        assert_eq!(
            strip_html_tags("A <span class=\"searchmatch\">Glob</span> of &amp; Ectoplasm"),
            "A Glob of & Ectoplasm"
        );
    }
}
