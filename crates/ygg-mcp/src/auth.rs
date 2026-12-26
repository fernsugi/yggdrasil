//! Who is calling: bearer tokens from the organization's identity provider
//! (OIDC, checked against its published keys), or static service tokens.

use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashMap};
use std::time::Duration;
use tokio::sync::RwLock;
use tokio::time::Instant;
use ygg_core::{Error, Result};
use ygg_engine::{Actor, Scope};

/// A static token for a service (a connector, a scheduler, a metrics scraper).
/// The config holds only the SHA-256 of the token, never the token.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenConfig {
    /// SHA-256 of the token, in hex.
    pub sha256: String,
    /// The identity that the token stands for.
    pub id: String,
    /// Groups of that identity.
    #[serde(default)]
    pub groups: Vec<String>,
    /// Permissions of that identity.
    pub scopes: Vec<Scope>,
}

/// Single sign-on through an OpenID Connect identity provider.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OidcConfig {
    /// The issuer, exactly as in the `iss` claim.
    pub issuer: String,
    /// The audience that tokens for Yggdrasil carry.
    pub audience: String,
    /// Where the signing keys are. Default: found through the issuer's
    /// `/.well-known/openid-configuration`.
    #[serde(default)]
    pub jwks_uri: Option<String>,
    /// The claim that holds the person id. Default `sub`.
    #[serde(default = "default_id_claim")]
    pub id_claim: String,
    /// The claim that holds the groups. Default `groups`.
    #[serde(default = "default_groups_claim")]
    pub groups_claim: String,
    /// Members of these groups get the admin permission.
    #[serde(default)]
    pub admin_groups: Vec<String>,
    /// Members of these groups get the emergency permission.
    #[serde(default)]
    pub emergency_groups: Vec<String>,
    /// These identities (service accounts) get the ingest permission.
    #[serde(default)]
    pub ingest_ids: Vec<String>,
}

fn default_id_claim() -> String {
    "sub".into()
}
fn default_groups_claim() -> String {
    "groups".into()
}

/// The `auth` section of the deployment config.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthConfig {
    /// Dev mode only: every request is this identity with every permission.
    /// The server refuses to start with this when it listens on a public address.
    #[serde(default)]
    pub dev_actor: Option<String>,
    /// Static service tokens.
    #[serde(default)]
    pub tokens: Vec<TokenConfig>,
    /// Single sign-on.
    #[serde(default)]
    pub oidc: Option<OidcConfig>,
}

/// SHA-256 of a token in hex, as stored in the config.
pub fn token_hash(token: &str) -> String {
    hex::encode(Sha256::digest(token.as_bytes()))
}

struct Oidc {
    cfg: OidcConfig,
    http: reqwest::Client,
    keys: RwLock<Option<Keys>>,
}

/// The keys of the identity provider.
#[derive(Clone)]
struct Keys {
    set: JwkSet,
    /// When they were fetched, and when that was tried last.
    fetched: Instant,
    tried: Instant,
}

/// How often the keys are fetched at most.
const KEYS_PAUSE: Duration = Duration::from_secs(30);
/// How long the keys count. A withdrawn key must not work much longer.
const KEYS_LAST: Duration = Duration::from_secs(3600);
/// The same for a token that does not name its key. When its signature is
/// wrong, nothing tells that the provider has a new key.
const KEYS_LAST_UNNAMED: Duration = Duration::from_secs(60);

/// Signing algorithms that are accepted. Symmetric ones (HS*) are not: with
/// published keys they would let anyone sign a token.
const ALGORITHMS: &[Algorithm] = &[
    Algorithm::RS256,
    Algorithm::RS384,
    Algorithm::RS512,
    Algorithm::PS256,
    Algorithm::PS384,
    Algorithm::PS512,
    Algorithm::ES256,
    Algorithm::ES384,
    Algorithm::EdDSA,
];

/// The keys decide who gets in, so nobody on the way may change them.
fn check_address(what: &str, url: &str) -> Result<()> {
    if ygg_http::clear_text(url) {
        return Err(Error::invalid(format!(
            "{what} is {url}: the signing keys must come over https (http works only for this machine and for a host name without a dot)"
        )));
    }
    Ok(())
}

impl Oidc {
    async fn fetch_keys(&self) -> Result<JwkSet> {
        let uri = match &self.cfg.jwks_uri {
            Some(u) => u.clone(),
            None => {
                let url = format!(
                    "{}/.well-known/openid-configuration",
                    self.cfg.issuer.trim_end_matches('/')
                );
                let doc: Value = self
                    .http
                    .get(&url)
                    .send()
                    .await
                    .map_err(Error::external)?
                    .error_for_status()
                    .map_err(Error::external)?
                    .json()
                    .await
                    .map_err(Error::external)?;
                let uri = doc.get("jwks_uri").and_then(Value::as_str);
                let uri = uri.ok_or_else(|| {
                    Error::external("the identity provider publishes no jwks_uri")
                })?;
                check_address(&format!("jwks_uri in {url}"), uri)?;
                uri.to_string()
            }
        };
        self.http
            .get(&uri)
            .send()
            .await
            .map_err(Error::external)?
            .error_for_status()
            .map_err(Error::external)?
            .json()
            .await
            .map_err(Error::external)
    }

    /// The key set. Fetched again when a key id is unknown or when the set is
    /// old, at most every 30 seconds. When the provider is away, the last set
    /// still counts.
    async fn keys(&self, need_kid: Option<&str>) -> Result<JwkSet> {
        let last = self.keys.read().await.clone();
        if let Some(keys) = &last {
            let good = match need_kid {
                Some(kid) => keys.set.find(kid).is_some() && keys.fetched.elapsed() < KEYS_LAST,
                None => keys.fetched.elapsed() < KEYS_LAST_UNNAMED,
            };
            if good || keys.tried.elapsed() < KEYS_PAUSE {
                return Ok(keys.set.clone());
            }
        }
        let fetched = self.fetch_keys().await;
        let now = Instant::now();
        let keys = match (fetched, last) {
            (Ok(set), _) => Keys {
                set,
                fetched: now,
                tried: now,
            },
            (Err(e), Some(last)) => {
                tracing::warn!(error = %e, "cannot fetch the keys of the identity provider");
                Keys { tried: now, ..last }
            }
            (Err(e), None) => return Err(e),
        };
        *self.keys.write().await = Some(keys.clone());
        Ok(keys.set)
    }

    async fn verify(&self, token: &str) -> Result<Actor> {
        let denied = |why: &str| Error::Denied(format!("token refused: {why}"));
        let header = decode_header(token).map_err(|_| denied("it is not a signed token"))?;
        if !ALGORITHMS.contains(&header.alg) {
            return Err(denied("its signing algorithm is not accepted"));
        }
        let set = self.keys(header.kid.as_deref()).await?;
        let jwk = match &header.kid {
            Some(kid) => set.find(kid),
            None if set.keys.len() == 1 => set.keys.first(),
            None => None,
        }
        .ok_or_else(|| denied("its signing key is not one of the identity provider's keys"))?;
        let key = DecodingKey::from_jwk(jwk)
            .map_err(|_| denied("the identity provider's key cannot be used"))?;
        let mut validation = Validation::new(header.alg);
        validation.validate_nbf = true;
        validation.set_audience(&[&self.cfg.audience]);
        validation.set_issuer(&[&self.cfg.issuer]);
        validation.set_required_spec_claims(&["exp", "iss", "aud"]);
        let claims = decode::<Map<String, Value>>(token, &key, &validation)
            .map_err(|e| denied(&e.to_string()))?
            .claims;

        let id = claims
            .get(&self.cfg.id_claim)
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| denied("it has no identity claim"))?;
        let groups: BTreeSet<String> = match claims.get(&self.cfg.groups_claim) {
            Some(Value::Array(items)) => items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect(),
            // Some providers send one group as a plain string. A group name
            // can have spaces and commas, so this is one name.
            Some(Value::String(s)) if !s.is_empty() => [s.clone()].into(),
            _ => BTreeSet::new(),
        };
        let mut scopes: BTreeSet<Scope> = [Scope::Read, Scope::Write].into();
        if self.cfg.admin_groups.iter().any(|g| groups.contains(g)) {
            scopes.insert(Scope::Admin);
        }
        if self.cfg.emergency_groups.iter().any(|g| groups.contains(g)) {
            scopes.insert(Scope::Emergency);
        }
        if self.cfg.ingest_ids.iter().any(|i| i == id) {
            scopes.insert(Scope::Ingest);
        }
        Ok(Actor {
            id: id.to_string(),
            groups,
            scopes,
        })
    }
}

/// The authenticator.
pub struct Auth {
    tokens: HashMap<String, Actor>,
    oidc: Option<Oidc>,
    dev: Option<Actor>,
}

impl Auth {
    /// Build from the config.
    pub fn new(cfg: AuthConfig, http: reqwest::Client) -> Result<Self> {
        let mut tokens = HashMap::new();
        for t in cfg.tokens {
            let ok = t.sha256.len() == 64 && t.sha256.bytes().all(|b| b.is_ascii_hexdigit());
            if !ok || t.id.is_empty() {
                return Err(Error::invalid(
                    "auth.tokens: each token needs an id and a sha256 (64 hex characters) of the token",
                ));
            }
            let actor = Actor {
                id: t.id,
                groups: t.groups.into_iter().collect(),
                scopes: t.scopes.into_iter().collect(),
            };
            tokens.insert(t.sha256.to_ascii_lowercase(), actor);
        }
        if let Some(oidc) = &cfg.oidc {
            match &oidc.jwks_uri {
                Some(uri) => check_address("auth.oidc.jwks_uri", uri)?,
                None => check_address("auth.oidc.issuer", &oidc.issuer)?,
            }
        }
        Ok(Self {
            tokens,
            oidc: cfg.oidc.map(|cfg| Oidc {
                cfg,
                http,
                keys: RwLock::new(None),
            }),
            dev: cfg.dev_actor.map(Actor::system),
        })
    }

    /// True when every request is let in as one identity (dev mode).
    pub fn is_open(&self) -> bool {
        self.dev.is_some()
    }

    /// True when no way to sign in is configured at all.
    pub fn is_empty(&self) -> bool {
        self.dev.is_none() && self.tokens.is_empty() && self.oidc.is_none()
    }

    /// Find out who sent a request from its bearer token.
    pub async fn authenticate(&self, bearer: Option<&str>) -> Result<Actor> {
        if let Some(dev) = &self.dev {
            return Ok(dev.clone());
        }
        let token = bearer
            .filter(|t| !t.is_empty())
            .ok_or_else(|| Error::Denied("a bearer token is needed".into()))?;
        if let Some(actor) = self.tokens.get(&token_hash(token)) {
            return Ok(actor.clone());
        }
        match &self.oidc {
            Some(oidc) => oidc.verify(token).await,
            None => Err(Error::Denied("token refused".into())),
        }
    }

    /// The OAuth protected-resource metadata (RFC 9728), so that MCP clients
    /// can find the identity provider.
    pub fn resource_metadata(&self, resource: &str) -> Option<Value> {
        self.oidc.as_ref().map(|o| {
            json!({
                "resource": resource,
                "authorization_servers": [o.cfg.issuer],
                "bearer_methods_supported": ["header"],
                "resource_name": "Yggdrasil",
            })
        })
    }
}
