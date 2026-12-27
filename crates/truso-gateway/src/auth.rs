//! Bearer tokens: making them and deciding what a request may do.

use axum::http::{HeaderMap, header};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::config::{TokenEntry, Tokens};
use crate::error::{ApiError, Code};
use crate::server::AppState;

/// What a token may do. No role implies another, [`Role::Admin`] included.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// Send commands.
    Send,
    /// Read what agents did.
    Read,
    /// Answer an open human wait.
    Reply,
    /// Erase an agent.
    Erase,
    /// Administer.
    Admin,
}

impl Role {
    pub(crate) const ALL: [Role; 5] = [
        Role::Send,
        Role::Read,
        Role::Reply,
        Role::Erase,
        Role::Admin,
    ];

    /// Its name in the tokens file.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Role::Send => "send",
            Role::Read => "read",
            Role::Reply => "reply",
            Role::Erase => "erase",
            Role::Admin => "admin",
        }
    }
}

/// The caller of a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Caller {
    /// The name of the token's entry, or `anonymous` with authentication off.
    pub(crate) name: String,
}

impl Caller {
    fn of(entry: Option<&TokenEntry>) -> Caller {
        Caller {
            name: entry.map_or_else(|| "anonymous".to_owned(), |e| e.name.clone()),
        }
    }
}

/// A new token, `truso_` and 64 lowercase hex characters of 32 random bytes,
/// and the lowercase hex SHA-256 of the whole token, as the tokens file
/// holds it.
///
/// # Panics
///
/// If the system's random number generator fails.
pub fn new_token() -> (String, String) {
    let mut bytes = [0u8; 32];
    aws_lc_rs::rand::fill(&mut bytes).expect("the system random number generator failed");
    let token = format!("truso_{}", hex(&bytes));
    let sha256 = hex(&Sha256::digest(token.as_bytes()));
    (token, sha256)
}

/// `bytes` as lowercase hex.
pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// The token of an `Authorization: Bearer <token>` header.
fn bearer(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, token) = value.split_once(' ')?;
    (scheme.eq_ignore_ascii_case("bearer") && !token.is_empty()).then_some(token)
}

/// The entry of `token`. Its hash is compared with every entry's in constant
/// time, a match or not.
fn find<'a>(tokens: &'a Tokens, token: &str) -> Option<&'a TokenEntry> {
    let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
    let mut found = None;
    for entry in &tokens.entries {
        if bool::from(entry.digest.ct_eq(&digest)) {
            found = Some(entry);
        }
    }
    found
}

/// The entry of the request's token, `None` with authentication off; else
/// 401.
fn entry<'a>(state: &'a AppState, headers: &HeaderMap) -> Result<Option<&'a TokenEntry>, ApiError> {
    let Some(tokens) = &state.config.tokens else {
        return Ok(None);
    };
    let found = bearer(headers).and_then(|token| find(tokens, token));
    found.map(Some).ok_or(ApiError::new(Code::Unauthorized))
}

/// Who the request is from, whatever it may do; else 401.
pub(crate) fn identify(state: &AppState, headers: &HeaderMap) -> Result<Caller, ApiError> {
    Ok(Caller::of(entry(state, headers)?))
}

/// Whether the request may act in `role` on agents of `agent_type`: first
/// who it is (401), then whether the token covers the type (403), then
/// whether the type is served (404), then the role (403).
pub(crate) fn authorize(
    state: &AppState,
    headers: &HeaderMap,
    role: Role,
    agent_type: &str,
) -> Result<Caller, ApiError> {
    let entry = entry(state, headers)?;
    if let Some(entry) = entry
        && !entry.types.iter().any(|t| t == "*" || t == agent_type)
    {
        return Err(ApiError::new(Code::Forbidden));
    }
    if !state.config.types.iter().any(|t| t == agent_type) {
        return Err(ApiError::new(Code::NotFound));
    }
    if let Some(entry) = entry
        && !entry.roles.contains(&role)
    {
        return Err(ApiError::new(Code::Forbidden));
    }
    Ok(Caller::of(entry))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use axum::http::HeaderValue;

    use super::*;
    use crate::config::GatewayConfig;
    use crate::hub::Hub;
    use crate::testing::Scripted;

    /// The lowercase hex SHA-256 of `token`.
    fn hash(token: &str) -> String {
        Sha256::digest(token.as_bytes())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    }

    fn entry(name: &str, token: &str, roles: &str, types: &str) -> String {
        format!(
            "[[token]]\nname = \"{name}\"\nsha256 = \"{}\"\nroles = {roles}\ntypes = {types}\n",
            hash(token)
        )
    }

    /// A gateway serving `counter` with `tokens`.
    async fn state(tokens: Option<&str>) -> AppState {
        let storage = Scripted::new(1);
        let config = GatewayConfig {
            types: vec!["counter".to_owned()],
            tokens: tokens.map(|t| Tokens::from_toml(t).unwrap()),
            ..GatewayConfig::default()
        };
        let hub = Hub::start(Arc::clone(&storage) as _, &config);
        let hub = hub.await.unwrap();
        AppState::new(storage, config, hub).unwrap()
    }

    async fn two_tokens() -> AppState {
        let file = [
            entry(
                "app",
                "app-token",
                r#"["send", "read"]"#,
                r#"["counter", "ledger"]"#,
            ),
            entry("ops", "ops-token", r#"["admin"]"#, r#"["*"]"#),
        ]
        .concat();
        state(Some(&file)).await
    }

    fn bearer(value: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(header::AUTHORIZATION, HeaderValue::from_str(value).unwrap());
        headers
    }

    fn outcome(
        state: &AppState,
        token: &str,
        role: Role,
        agent_type: &str,
    ) -> Result<String, Code> {
        authorize(state, &bearer(&format!("Bearer {token}")), role, agent_type)
            .map(|c| c.name)
            .map_err(|e| e.code)
    }

    #[test]
    fn new_token_has_the_format_and_its_hash_matches() {
        let (token, sha) = new_token();
        let hex = token.strip_prefix("truso_").expect("prefix");
        assert_eq!(hex.len(), 64);
        assert!(hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
        assert_eq!(sha, hash(&token));
        assert_ne!(new_token().0, token);
    }

    #[tokio::test]
    async fn a_known_token_is_its_entry() {
        let state = two_tokens().await;
        assert_eq!(
            outcome(&state, "app-token", Role::Send, "counter"),
            Ok("app".to_owned())
        );
        assert_eq!(
            outcome(&state, "ops-token", Role::Admin, "counter"),
            Ok("ops".to_owned())
        );
        // The scheme is case-insensitive.
        let caller = authorize(&state, &bearer("bearer app-token"), Role::Read, "counter");
        assert_eq!(caller.unwrap().name, "app");
    }

    #[tokio::test]
    async fn unknown_token_is_401() {
        let state = two_tokens().await;
        for token in ["other", "app-token ", "APP-TOKEN", &hash("app-token")] {
            assert_eq!(
                outcome(&state, token, Role::Send, "counter"),
                Err(Code::Unauthorized),
                "{token}"
            );
        }
        let caller = |token| identify(&state, &bearer(&format!("Bearer {token}")));
        assert_eq!(caller("other").map_err(|e| e.code), Err(Code::Unauthorized));
        // Known, whatever it may do.
        assert_eq!(caller("ops-token").unwrap().name, "ops");
    }

    #[tokio::test]
    async fn missing_or_malformed_authorization_is_401() {
        let state = two_tokens().await;
        let mut cases = vec![HeaderMap::new()];
        for value in [
            "app-token",
            "Basic app-token",
            "Bearer",
            "Bearer ",
            "Bearerapp-token",
        ] {
            cases.push(bearer(value));
        }
        let mut not_text = HeaderMap::new();
        not_text.insert(
            header::AUTHORIZATION,
            HeaderValue::from_bytes(b"Bearer \xff").unwrap(),
        );
        cases.push(not_text);
        for headers in cases {
            let result = authorize(&state, &headers, Role::Send, "counter");
            assert_eq!(
                result.map_err(|e| e.code),
                Err(Code::Unauthorized),
                "{headers:?}"
            );
        }
    }

    #[tokio::test]
    async fn token_without_the_type_is_403_even_for_an_unserved_type() {
        let state = two_tokens().await;
        assert_eq!(
            outcome(&state, "app-token", Role::Send, "nothing"),
            Err(Code::Forbidden)
        );
        // A type the token names but the gateway does not serve.
        assert_eq!(
            outcome(&state, "app-token", Role::Send, "ledger"),
            Err(Code::NotFound)
        );
    }

    #[tokio::test]
    async fn star_token_gets_404_for_an_unserved_type() {
        let state = two_tokens().await;
        // Whatever the role: the type is checked first.
        for role in Role::ALL {
            assert_eq!(
                outcome(&state, "ops-token", role, "nothing"),
                Err(Code::NotFound),
                "{role:?}"
            );
        }
    }

    #[tokio::test]
    async fn token_without_the_role_is_403() {
        let state = two_tokens().await;
        for role in [Role::Reply, Role::Erase, Role::Admin] {
            assert_eq!(
                outcome(&state, "app-token", role, "counter"),
                Err(Code::Forbidden),
                "{role:?}"
            );
        }
    }

    #[tokio::test]
    async fn admin_does_not_imply_send() {
        let state = two_tokens().await;
        for role in [Role::Send, Role::Read, Role::Reply, Role::Erase] {
            assert_eq!(
                outcome(&state, "ops-token", role, "counter"),
                Err(Code::Forbidden),
                "{role:?}"
            );
        }
    }

    #[tokio::test]
    async fn without_tokens_every_request_is_anonymous_with_every_role() {
        let state = state(None).await;
        for role in Role::ALL {
            let caller = authorize(&state, &HeaderMap::new(), role, "counter");
            assert_eq!(caller.unwrap().name, "anonymous");
        }
        let unserved = authorize(&state, &HeaderMap::new(), Role::Send, "nothing");
        assert_eq!(unserved.map_err(|e| e.code), Err(Code::NotFound));
    }
}
