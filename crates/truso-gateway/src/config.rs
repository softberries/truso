//! [`GatewayConfig`] and the tokens file.

use std::fmt;
use std::net::SocketAddr;
use std::time::Duration;

use toml::Value;

use crate::auth::Role;
use crate::error::GatewayError;

/// What [`crate::serve`] runs with. [`Default`] gives the gateway's standard
/// values, with no types served and no tokens.
#[derive(Debug, Clone)]
pub struct GatewayConfig {
    /// Address to listen on. Anything but loopback requires `tokens`.
    pub listen: SocketAddr,
    /// The agent types served; each must be set up in storage.
    pub types: Vec<String>,
    /// Who may call. `None` turns authentication off: every request may do
    /// everything.
    pub tokens: Option<Tokens>,
    /// How long a request that waits for a result waits, unless it says.
    pub wait_timeout: Duration,
    /// The longest wait a request may ask for.
    pub max_wait_timeout: Duration,
    /// Most records a follower keeps.
    pub window_records: usize,
    /// Longest a follower keeps a record.
    pub window_age: Duration,
    /// Entries of a listing whose request gives no `limit`.
    pub default_limit: usize,
    /// The highest `limit` of a listing.
    pub max_limit: usize,
    /// Most records one request reads.
    pub max_scan_records: usize,
    /// Most requests waiting for a result at once.
    pub max_waits: usize,
    /// Most open streams at once.
    pub max_streams: usize,
    /// Most listings (outputs, journal, dead letters, owners) read from
    /// storage at once. On Kafka each takes a client of its own.
    pub max_reads: usize,
    /// Longest a request may take that does not wait for a result, and
    /// longest storing the command of one that does may take. How long a
    /// stream stays open is not limited.
    pub request_timeout: Duration,
    /// Time between heartbeats of a stream.
    pub sse_heartbeat: Duration,
    /// Delay before a failed follower is first restarted; it then doubles.
    pub follower_backoff: Duration,
    /// The longest delay before a follower is restarted.
    pub max_follower_backoff: Duration,
    /// Bytes of the storage's `max_record_bytes` a request body may not use.
    pub body_headroom_bytes: usize,
}

impl Default for GatewayConfig {
    fn default() -> GatewayConfig {
        GatewayConfig {
            listen: SocketAddr::from(([127, 0, 0, 1], 8080)),
            types: Vec::new(),
            tokens: None,
            wait_timeout: Duration::from_secs(30),
            max_wait_timeout: Duration::from_secs(120),
            window_records: 10_000,
            window_age: Duration::from_secs(60),
            default_limit: 100,
            max_limit: 1_000,
            max_scan_records: 10_000,
            max_waits: 10_000,
            max_streams: 1_000,
            max_reads: 64,
            request_timeout: Duration::from_secs(30),
            sse_heartbeat: Duration::from_secs(15),
            follower_backoff: Duration::from_millis(100),
            max_follower_backoff: Duration::from_secs(5),
            body_headroom_bytes: 4_096,
        }
    }
}

/// The parsed tokens file. `Debug` prints the entry names only.
#[derive(Clone)]
pub struct Tokens {
    pub(crate) entries: Vec<TokenEntry>,
}

/// One `[[token]]` of the tokens file.
#[derive(Clone)]
pub(crate) struct TokenEntry {
    pub(crate) name: String,
    /// SHA-256 of the token.
    pub(crate) digest: [u8; 32],
    pub(crate) roles: Vec<Role>,
    /// Agent types the token may use; `*` is every type.
    pub(crate) types: Vec<String>,
}

impl fmt::Debug for Tokens {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<&str> = self.entries.iter().map(|e| e.name.as_str()).collect();
        f.debug_tuple("Tokens").field(&names).finish()
    }
}

impl Tokens {
    /// Parses a tokens file:
    ///
    /// ```toml
    /// [[token]]
    /// name = "billing-app"
    /// sha256 = "<64 lowercase hex>"   # of the whole token
    /// roles = ["send", "read"]        # send, read, reply, erase, admin
    /// types = ["counter"]             # or ["*"]
    /// ```
    ///
    /// Fails with [`GatewayError::Config`] on an unknown role or field, a
    /// `sha256` that is not 64 lowercase hex characters, a duplicate `name` or
    /// `sha256`,
    /// an empty `roles` or `types`, or a `name` that looks like a token or
    /// its hash. The message names the entry by `name` (by position if the
    /// name is what is wrong) and never quotes a value of the file.
    pub fn from_toml(text: &str) -> Result<Tokens, GatewayError> {
        // The parser's own message quotes the file, which holds hashes and
        // may, by mistake, hold a token: only the line is taken from it.
        let mut file: toml::Table = toml::from_str(text).map_err(|e| {
            let line = e.span().map_or_else(String::new, |span| {
                let before = text.bytes().take(span.start);
                format!(" at line {}", before.filter(|b| *b == b'\n').count() + 1)
            });
            refuse(&format!("not valid TOML{line}"))
        })?;
        let tables = match file.remove("token") {
            None => Vec::new(),
            Some(Value::Array(tables)) => tables,
            Some(_) => return Err(refuse("`token` must be [[token]] tables")),
        };
        if !file.is_empty() {
            return Err(refuse("unknown field; only [[token]] tables are allowed"));
        }
        let mut entries: Vec<TokenEntry> = Vec::new();
        for (index, table) in tables.iter().enumerate() {
            let entry = TokenEntry::parse(index + 1, table)?;
            if entries.iter().any(|e| e.name == entry.name) {
                let name = entry.name.escape_debug();
                return Err(refuse(&format!("entry `{name}`: duplicate name")));
            }
            // Removing one of two such entries would not revoke the token.
            if let Some(other) = entries.iter().find(|e| e.digest == entry.digest) {
                let (first, second) = (other.name.escape_debug(), entry.name.escape_debug());
                return Err(refuse(&format!(
                    "entries `{first}` and `{second}`: same sha256"
                )));
            }
            entries.push(entry);
        }
        Ok(Tokens { entries })
    }
}

/// The fields of a `[[token]]` table.
const FIELDS: [&str; 4] = ["name", "sha256", "roles", "types"];

/// A refusal of the tokens file. `what` quotes no value of the file but an
/// entry's checked name.
fn refuse(what: &str) -> GatewayError {
    GatewayError::Config(format!("tokens file: {what}"))
}

impl TokenEntry {
    /// The `number`th entry of the file, from 1.
    fn parse(number: usize, table: &Value) -> Result<TokenEntry, GatewayError> {
        let by_number = |what: &str| refuse(&format!("entry {number}: {what}"));
        let table = table.as_table().ok_or_else(|| by_number("not a table"))?;
        let name = table
            .get("name")
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
            .ok_or_else(|| by_number("`name` must be a non-empty string"))?;
        // Names are logged and printed: a token or hash put there by mistake
        // must not be.
        if looks_secret(name) {
            return Err(by_number("`name` looks like a token or a hash"));
        }
        let fail = |what: &str| refuse(&format!("entry `{}`: {what}", name.escape_debug()));
        if table.keys().any(|key| !FIELDS.contains(&key.as_str())) {
            return Err(fail(
                "unknown field; the fields are name, sha256, roles, types",
            ));
        }
        let digest = table
            .get("sha256")
            .and_then(Value::as_str)
            .and_then(parse_digest)
            .ok_or_else(|| fail("`sha256` must be 64 lowercase hex characters"))?;
        let strings = |field: &str| -> Option<Vec<&str>> {
            let values = table.get(field)?.as_array()?;
            if values.is_empty() {
                return None;
            }
            values.iter().map(Value::as_str).collect()
        };
        let roles = strings("roles")
            .ok_or_else(|| fail("`roles` must be a non-empty array of role names"))?
            .into_iter()
            .map(|role| {
                Role::ALL
                    .into_iter()
                    .find(|r| r.as_str() == role)
                    .ok_or_else(|| {
                        fail("unknown role; the roles are send, read, reply, erase, admin")
                    })
            })
            .collect::<Result<_, _>>()?;
        let types = strings("types")
            .ok_or_else(|| fail("`types` must be a non-empty array of agent types, or [\"*\"]"))?
            .into_iter()
            .map(str::to_owned)
            .collect();
        Ok(TokenEntry {
            name: name.to_owned(),
            digest,
            roles,
            types,
        })
    }
}

/// Whether `name` holds a token prefix or 64 hex characters in a row.
fn looks_secret(name: &str) -> bool {
    name.contains("truso_")
        || name
            .split(|c: char| !c.is_ascii_hexdigit())
            .any(|run| run.len() >= 64)
}

/// The bytes of 64 lowercase hex characters.
fn parse_digest(hex: &str) -> Option<[u8; 32]> {
    let digit = |b: u8| match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        _ => None,
    };
    if hex.len() != 64 {
        return None;
    }
    let mut digest = [0u8; 32];
    let (pairs, _) = hex.as_bytes().as_chunks::<2>();
    for (byte, [high, low]) in digest.iter_mut().zip(pairs) {
        *byte = digit(*high)? << 4 | digit(*low)?;
    }
    Some(digest)
}

#[cfg(test)]
mod tests {
    use super::*;

    const HASH: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    fn entry(name: &str, sha256: &str, roles: &str, types: &str) -> String {
        format!(
            "[[token]]\nname = \"{name}\"\nsha256 = \"{sha256}\"\nroles = {roles}\ntypes = {types}\n"
        )
    }

    fn good(name: &str) -> String {
        entry(name, HASH, r#"["send", "read"]"#, r#"["counter"]"#)
    }

    #[test]
    fn tokens_file_parses() {
        let all = entry(
            "ops",
            &"f".repeat(64),
            r#"["send", "read", "reply", "erase", "admin"]"#,
            r#"["*"]"#,
        );
        let tokens = Tokens::from_toml(&format!("{}{all}", good("billing-app"))).unwrap();
        let [a, b] = tokens.entries.as_slice() else {
            panic!("two entries");
        };
        assert_eq!(a.name, "billing-app");
        assert_eq!(a.digest[..2], [0x01, 0x23]);
        assert_eq!(a.roles, [Role::Send, Role::Read]);
        assert_eq!(a.types, ["counter"]);
        assert_eq!(b.digest, [0xff; 32]);
        assert_eq!(
            b.roles,
            [
                Role::Send,
                Role::Read,
                Role::Reply,
                Role::Erase,
                Role::Admin
            ]
        );
        assert_eq!(b.types, ["*"]);
    }

    #[test]
    fn tokens_file_refusals() {
        let ok = r#"["send"]"#;
        let types = r#"["counter"]"#;
        let upper = HASH.to_uppercase();
        // (file, what the message holds)
        let cases = [
            (entry("app", HASH, r#"["write"]"#, types), "`app`"),
            (entry("app", &HASH[1..], ok, types), "`app`"),
            (entry("app", &upper, ok, types), "`app`"),
            (entry("app", &"g".repeat(64), ok, types), "`app`"),
            (format!("{}{}", good("app"), good("app")), "`app`"),
            // One hash in two entries: deleting one would not revoke it.
            (
                format!("{}{}", good("app"), good("other")),
                "entries `app` and `other`",
            ),
            (entry("app", HASH, "[]", types), "`app`"),
            (entry("app", HASH, ok, "[]"), "`app`"),
            (format!("{}extra = \"{HASH}\"\n", good("app")), "`app`"),
            (format!("{}{HASH} = 1\n", good("app")), "`app`"),
            (format!("other = \"{HASH}\"\n{}", good("app")), "unknown"),
            // Wrong kinds of value.
            (entry("app", HASH, &format!("\"{HASH}\""), types), "`app`"),
            (entry("app", HASH, ok, &format!("\"{HASH}\"")), "`app`"),
            (entry("app", HASH, &format!("[\"{HASH}\"]"), types), "`app`"),
            (format!("token = \"{HASH}\""), "[[token]]"),
            // Missing fields.
            (format!("[[token]]\nsha256 = \"{HASH}\""), "1"),
            ("[[token]]\nname = \"app\"".to_owned(), "`app`"),
            // A name that is, or holds, a hash or a token.
            (entry(HASH, "app", ok, types), "entry 1"),
            (entry(&format!("truso_{HASH}"), HASH, ok, types), "entry 1"),
            // Not TOML: the message must not quote the line.
            (format!("[[token]]\nsha256 = \"{HASH}"), "line 2"),
        ];
        for (file, holds) in cases {
            let Err(GatewayError::Config(msg)) = Tokens::from_toml(&file) else {
                panic!("accepted: {file}");
            };
            assert!(msg.contains(holds), "{msg}: no {holds} for {file}");
            let lower = msg.to_lowercase();
            assert!(!lower.contains(&HASH[1..17]), "{msg}");
            assert!(!lower.contains(&"f".repeat(16)), "{msg}");
            assert!(!lower.contains(&"g".repeat(16)), "{msg}");
        }
    }

    #[test]
    fn debug_of_tokens_and_config_holds_no_hash() {
        let tokens = Tokens::from_toml(&good("billing-app")).unwrap();
        let config = GatewayConfig {
            tokens: Some(tokens.clone()),
            ..GatewayConfig::default()
        };
        assert_eq!(format!("{tokens:?}"), r#"Tokens(["billing-app"])"#);
        let shown = format!("{config:?}{config:#?}");
        assert!(shown.contains("billing-app"), "{shown}");
        // Neither as text nor as bytes.
        assert!(!shown.contains(&HASH[..16]), "{shown}");
        assert!(!shown.contains("1, 35, 69"), "{shown}");
        assert!(!shown.contains("digest"), "{shown}");
    }

    #[test]
    fn default_config_holds_the_standard_values() {
        let c = GatewayConfig::default();
        assert_eq!(c.listen.to_string(), "127.0.0.1:8080");
        assert!(c.types.is_empty() && c.tokens.is_none());
        assert_eq!(c.wait_timeout, Duration::from_millis(30_000));
        assert_eq!(c.max_wait_timeout, Duration::from_millis(120_000));
        assert_eq!((c.window_records, c.window_age.as_secs()), (10_000, 60));
        assert_eq!((c.default_limit, c.max_limit), (100, 1_000));
        assert_eq!(c.max_scan_records, 10_000);
        assert_eq!((c.max_waits, c.max_streams), (10_000, 1_000));
        assert_eq!(c.max_reads, 64);
        assert_eq!(c.request_timeout, Duration::from_secs(30));
        assert_eq!(c.sse_heartbeat, Duration::from_secs(15));
        assert_eq!(c.follower_backoff, Duration::from_millis(100));
        assert_eq!(c.max_follower_backoff, Duration::from_secs(5));
        assert_eq!(c.body_headroom_bytes, 4_096);
    }
}
