use thiserror::Error;

pub type Result<T> = std::result::Result<T, CoreError>;

#[derive(Debug, Error)]
pub enum CoreError {
    #[error("No GW2 API key configured for this request. Please add your GW2 API key in Settings.")]
    MissingApiKey,

    #[error("Your GW2 API key is missing the '{0}' permission. Update your key at account.arena.net/applications to include '{0}'.")]
    MissingPermission(String),

    #[error("GW2 API error (HTTP {status}): {message}")]
    ApiError { status: u16, message: String },

    #[error("HTTP request failed: {0}")]
    Http(#[from] reqwest::Error),

    #[error("Database error: {0}")]
    Db(#[from] sqlx::Error),

    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("Not found: {0}")]
    NotFound(String),

    #[error("{0}")]
    Other(String),
}
