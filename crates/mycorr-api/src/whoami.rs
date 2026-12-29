//! Who a token is.

use serde::Deserialize;

use crate::error::ApiError;
use crate::http::Client;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct WhoAmI {
    /// `None` for an id with no account, such as a service account.
    pub email: Option<String>,
    pub org: Option<Org>,
    /// `read` or `write`.
    pub scope: String,
    pub token: TokenFacts,
    /// Whether rows can be loaded into an existing table. A server older than
    /// the field has no such door.
    #[serde(default)]
    pub table_loads: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Org {
    pub id: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct TokenFacts {
    /// Unix seconds.
    pub expires_at: i64,
}

/// # Errors
/// When the server refuses the client's token or cannot be reached.
pub fn fetch(client: &Client) -> Result<WhoAmI, ApiError> {
    client.get_json("/server/api/whoami")
}
