//! API keys on a single node. The users and their keys come from a file in the format of the Python server
//! (chromadb/auth/token_authn: users with an id, a tenant, databases and tokens), and the server answers as Chroma
//! Cloud does: 401 without a valid key, 403 outside the tenant and the databases of the key, and the identity of the
//! key.

use std::collections::{HashMap, HashSet};
use std::future::{ready, Future};
use std::pin::Pin;

use axum::http::{HeaderMap, StatusCode};
use chroma_api_types::GetUserIdentityResponse;
use chroma_types::Collection;
use figment::providers::{Format, Yaml};
use serde::Deserialize;

use crate::auth::{AuthError, AuthenticateAndAuthorize, AuthzAction, AuthzResource};
use crate::config::FrontendServerConfig;

/// Every tenant, or every database of a tenant, as in the Python server.
const ALL: &str = "*";

/// The header that carries the key, as `chroma_auth_token_transport_header` in the Python server. Without the setting
/// the key is taken from either: `X-Chroma-Token`, as Chroma Cloud, or `Authorization: Bearer`, the default of the
/// Python server.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum TokenTransportHeader {
    /// `Authorization: Bearer <key>`
    Authorization,
    /// `X-Chroma-Token: <key>`
    XChromaToken,
}

impl TryFrom<&str> for TokenTransportHeader {
    type Error = TokenAuthenticationError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        match value {
            "Authorization" => Ok(Self::Authorization),
            "X-Chroma-Token" => Ok(Self::XChromaToken),
            _ => Err(TokenAuthenticationError::InvalidHeader(value.to_string())),
        }
    }
}

#[derive(Debug, Deserialize)]
struct CredentialsFile {
    users: Vec<CredentialsUser>,
}

#[derive(Debug, Deserialize)]
struct CredentialsUser {
    id: String,
    tenant: Option<String>,
    databases: Option<Vec<String>>,
    tokens: Vec<String>,
}

#[derive(Clone, Debug, PartialEq)]
struct User {
    id: String,
    tenant: String,
    databases: Vec<String>,
}

#[derive(thiserror::Error, Debug)]
pub enum TokenAuthenticationError {
    #[error("Both credentials file and credentials found. Please provide only one.")]
    Both,
    #[error("Could not read the credentials file {0}: {1}")]
    File(String, String),
    #[error("Invalid token. Must contain only ASCII letters, digits, and punctuation.")]
    InvalidToken,
    #[error(
        "Token already in use: wanted to use it for user {0} but it's already in use by user {1}"
    )]
    TokenInUse(String, String),
    #[error("Invalid token transport header: {0}. Must be one of [Authorization, X-Chroma-Token]")]
    InvalidHeader(String),
}

// As the Python server (chromadb/auth/token_authn): ASCII letters, digits and punctuation.
fn valid_token(token: &str) -> bool {
    token
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c.is_ascii_punctuation())
}

#[derive(Debug)]
pub struct TokenAuthentication {
    users: HashMap<String, User>,
    /// The header of the setting; without it, either header.
    header: Option<TokenTransportHeader>,
}

impl TokenAuthentication {
    /// The keys of the server configuration, or None when it names neither a credentials file nor a key: the server
    /// then allows every request, as without an authentication provider.
    pub fn from_config(
        config: &FrontendServerConfig,
    ) -> Result<Option<Self>, TokenAuthenticationError> {
        let header = config
            .auth_token_transport_header
            .as_deref()
            .map(TokenTransportHeader::try_from)
            .transpose()?;
        let users = match (
            &config.server_authn_credentials_file,
            &config.server_authn_credentials,
        ) {
            (Some(_), Some(_)) => return Err(TokenAuthenticationError::Both),
            (Some(path), None) => {
                let read_error = |err: &dyn std::fmt::Display| {
                    TokenAuthenticationError::File(path.clone(), err.to_string())
                };
                let content = std::fs::read_to_string(path).map_err(|err| read_error(&err))?;
                let file: CredentialsFile = figment::Figment::from(Yaml::string(&content))
                    .extract()
                    .map_err(|err| read_error(&err))?;
                file.users
                    .into_iter()
                    .map(|user| {
                        (
                            User {
                                id: user.id,
                                tenant: user.tenant.unwrap_or_else(|| ALL.to_string()),
                                databases: user.databases.unwrap_or_else(|| vec![ALL.to_string()]),
                            },
                            user.tokens,
                        )
                    })
                    .collect::<Vec<_>>()
            }
            // A single key, as `chroma_server_authn_credentials`: the anonymous user of every tenant.
            (None, Some(key)) => vec![(
                User {
                    id: "anonymous".to_string(),
                    tenant: ALL.to_string(),
                    databases: vec![ALL.to_string()],
                },
                vec![key.clone()],
            )],
            (None, None) => return Ok(None),
        };
        let mut by_token: HashMap<String, User> = HashMap::new();
        for (user, tokens) in users {
            for token in tokens {
                if !valid_token(&token) {
                    return Err(TokenAuthenticationError::InvalidToken);
                }
                if let Some(other) = by_token.get(&token) {
                    if *other != user {
                        return Err(TokenAuthenticationError::TokenInUse(
                            user.id.clone(),
                            other.id.clone(),
                        ));
                    }
                }
                by_token.insert(token, user.clone());
            }
        }
        Ok(Some(Self {
            users: by_token,
            header,
        }))
    }

    /// The user of the key in the request, or 401.
    fn authenticate(&self, headers: &HeaderMap) -> Result<&User, AuthError> {
        let unauthorized = || AuthError(StatusCode::UNAUTHORIZED);
        let x_chroma_token = || {
            headers
                .get("x-chroma-token")
                .and_then(|value| value.to_str().ok())
                .map(str::trim)
        };
        // An `Authorization` that is not `Bearer <key>`, as the Basic of a proxy, carries no key.
        let bearer = || {
            headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.strip_prefix("Bearer "))
                .map(str::trim)
        };
        let token = match self.header {
            Some(TokenTransportHeader::XChromaToken) => x_chroma_token(),
            Some(TokenTransportHeader::Authorization) => bearer(),
            // Without the setting, either header; two different keys are refused, not chosen between.
            None => match (x_chroma_token(), bearer()) {
                (Some(a), Some(b)) if a != b => return Err(unauthorized()),
                (a, b) => a.or(b),
            },
        }
        .ok_or_else(unauthorized)?;
        if !valid_token(token) {
            return Err(unauthorized());
        }
        self.users.get(token).ok_or_else(unauthorized)
    }

    /// As the keys of Chroma Cloud: a key sees its tenant only, and a key of some databases sees those databases only,
    /// may list the databases of its tenant but not create or delete one. A key of every tenant may do anything.
    fn authorize(
        &self,
        user: &User,
        action: AuthzAction,
        resource: &AuthzResource,
    ) -> Result<(), AuthError> {
        let forbidden = || Err(AuthError(StatusCode::FORBIDDEN));
        if user.tenant == ALL {
            return Ok(());
        }
        // Tenants and the whole server belong to no tenant key.
        if matches!(action, AuthzAction::CreateTenant | AuthzAction::Reset) {
            return forbidden();
        }
        if resource.tenant.as_deref() != Some(user.tenant.as_str()) {
            return forbidden();
        }
        if user.databases.iter().any(|database| database == ALL) {
            return Ok(());
        }
        match action {
            AuthzAction::GetTenant | AuthzAction::ListDatabases => Ok(()),
            AuthzAction::CreateDatabase
            | AuthzAction::DeleteDatabase
            | AuthzAction::UpdateTenant => forbidden(),
            _ => match &resource.database {
                Some(database) if user.databases.contains(database) => Ok(()),
                _ => forbidden(),
            },
        }
    }

    // As Chroma Cloud, an empty list of databases for a key of every database.
    fn identity(user: &User) -> GetUserIdentityResponse {
        GetUserIdentityResponse {
            user_id: user.id.clone(),
            tenant: user.tenant.clone(),
            databases: if user.databases.iter().any(|database| database == ALL) {
                HashSet::new()
            } else {
                user.databases.iter().cloned().collect()
            },
        }
    }

    fn check(
        &self,
        headers: &HeaderMap,
        action: AuthzAction,
        resource: &AuthzResource,
    ) -> Result<GetUserIdentityResponse, AuthError> {
        let user = self.authenticate(headers)?;
        self.authorize(user, action, resource)?;
        Ok(Self::identity(user))
    }
}

impl AuthenticateAndAuthorize for TokenAuthentication {
    fn authenticate_and_authorize(
        &self,
        headers: &HeaderMap,
        action: AuthzAction,
        resource: AuthzResource,
    ) -> Pin<Box<dyn Future<Output = Result<GetUserIdentityResponse, AuthError>> + Send>> {
        Box::pin(ready(self.check(headers, action, &resource)))
    }

    fn authenticate_and_authorize_collection(
        &self,
        headers: &HeaderMap,
        action: AuthzAction,
        resource: AuthzResource,
        _collection: Collection,
    ) -> Pin<Box<dyn Future<Output = Result<GetUserIdentityResponse, AuthError>> + Send>> {
        Box::pin(ready(self.check(headers, action, &resource)))
    }

    fn get_user_identity(
        &self,
        headers: &HeaderMap,
    ) -> Pin<Box<dyn Future<Output = Result<GetUserIdentityResponse, AuthError>> + Send>> {
        Box::pin(ready(self.authenticate(headers).map(Self::identity)))
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use axum::http::{HeaderMap, HeaderValue, StatusCode};

    use super::{TokenAuthentication, TokenAuthenticationError};
    use crate::auth::{AuthzAction, AuthzResource};
    use crate::config::FrontendServerConfig;

    const CREDENTIALS: &str = r#"
users:
  - id: admin
    tokens:
      - admin-token
  - id: team_a
    role: writer
    tenant: tenant_a
    tokens:
      - token-a
  - id: team_a_db
    tenant: tenant_a
    databases:
      - db_a
    tokens:
      - token-a-db
"#;

    fn auth_with(credentials: &str, header: Option<&str>) -> TokenAuthentication {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(credentials.as_bytes()).unwrap();
        let mut config = FrontendServerConfig::single_node_default();
        config.server_authn_credentials_file = Some(file.path().to_str().unwrap().to_string());
        config.auth_token_transport_header = header.map(str::to_string);
        TokenAuthentication::from_config(&config).unwrap().unwrap()
    }

    fn token(key: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert("x-chroma-token", HeaderValue::from_str(key).unwrap());
        headers
    }

    fn resource(tenant: &str, database: Option<&str>) -> AuthzResource {
        AuthzResource {
            tenant: Some(tenant.to_string()),
            database: database.map(str::to_string),
            collection: None,
        }
    }

    fn status(
        auth: &TokenAuthentication,
        headers: &HeaderMap,
        action: AuthzAction,
        resource: AuthzResource,
    ) -> StatusCode {
        match auth.check(headers, action, &resource) {
            Ok(_) => StatusCode::OK,
            Err(err) => err.0,
        }
    }

    // The answers of Chroma Cloud: 401 without a valid key, 403 outside the tenant and the databases of the key.
    #[test]
    fn keys_answer_as_chroma_cloud() {
        let auth = auth_with(CREDENTIALS, None);
        let list = AuthzAction::ListCollections;
        assert_eq!(
            status(
                &auth,
                &HeaderMap::new(),
                list,
                resource("tenant_a", Some("db_a"))
            ),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            status(
                &auth,
                &token("wrong"),
                list,
                resource("tenant_a", Some("db_a"))
            ),
            StatusCode::UNAUTHORIZED
        );
        // The tenant key: every database of its tenant, no other tenant.
        let a = token("token-a");
        assert_eq!(
            status(&auth, &a, list, resource("tenant_a", Some("db_a"))),
            StatusCode::OK
        );
        assert_eq!(
            status(&auth, &a, list, resource("tenant_a", Some("other"))),
            StatusCode::OK
        );
        assert_eq!(
            status(
                &auth,
                &a,
                AuthzAction::CreateDatabase,
                resource("tenant_a", Some("new"))
            ),
            StatusCode::OK
        );
        assert_eq!(
            status(&auth, &a, list, resource("tenant_b", Some("db_b"))),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            status(
                &auth,
                &a,
                AuthzAction::GetTenant,
                resource("default_tenant", None)
            ),
            StatusCode::FORBIDDEN
        );
        // The key of one database: that database, the list of the databases, nothing else.
        let db = token("token-a-db");
        assert_eq!(
            status(&auth, &db, list, resource("tenant_a", Some("db_a"))),
            StatusCode::OK
        );
        assert_eq!(
            status(
                &auth,
                &db,
                AuthzAction::ListDatabases,
                resource("tenant_a", None)
            ),
            StatusCode::OK
        );
        assert_eq!(
            status(&auth, &db, list, resource("tenant_a", Some("other"))),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            status(
                &auth,
                &db,
                AuthzAction::CreateDatabase,
                resource("tenant_a", Some("new"))
            ),
            StatusCode::FORBIDDEN
        );
        // The key of every tenant.
        let admin = token("admin-token");
        assert_eq!(
            status(&auth, &admin, list, resource("tenant_b", Some("db_b"))),
            StatusCode::OK
        );
        assert_eq!(
            status(
                &auth,
                &admin,
                AuthzAction::CreateTenant,
                resource("new", None)
            ),
            StatusCode::OK
        );
        assert_eq!(
            status(&auth, &a, AuthzAction::CreateTenant, resource("new", None)),
            StatusCode::FORBIDDEN
        );
    }

    #[test]
    fn identity_is_the_identity_of_the_key() {
        let auth = auth_with(CREDENTIALS, None);
        let identity =
            TokenAuthentication::identity(auth.authenticate(&token("token-a-db")).unwrap());
        assert_eq!(identity.user_id, "team_a_db");
        assert_eq!(identity.tenant, "tenant_a");
        assert_eq!(
            identity.databases,
            ["db_a".to_string()].into_iter().collect()
        );
        // As Chroma Cloud, a key of every database has an empty list of databases.
        let identity = TokenAuthentication::identity(auth.authenticate(&token("token-a")).unwrap());
        assert!(identity.databases.is_empty());
    }

    fn headers(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for (name, value) in pairs {
            headers.append(*name, HeaderValue::from_static(value));
        }
        headers
    }

    fn user_of(auth: &TokenAuthentication, headers: &HeaderMap) -> Option<String> {
        auth.authenticate(headers).ok().map(|user| user.id.clone())
    }

    // Without the setting, the key in either header: `X-Chroma-Token` as Chroma Cloud, `Authorization: Bearer` as the
    // default of the Python server and the clients and consoles that send it.
    #[test]
    fn without_the_setting_the_key_travels_in_either_header() {
        let auth = auth_with(CREDENTIALS, None);
        let team_a = Some("team_a".to_string());
        assert_eq!(
            user_of(&auth, &headers(&[("x-chroma-token", "token-a")])),
            team_a
        );
        assert_eq!(
            user_of(&auth, &headers(&[("authorization", "Bearer token-a")])),
            team_a
        );
        // Both, with the same key.
        assert_eq!(
            user_of(
                &auth,
                &headers(&[
                    ("x-chroma-token", "token-a"),
                    ("authorization", "Bearer token-a")
                ])
            ),
            team_a
        );
        // Both, with two different keys: no guess of which one is meant, even when both are valid.
        assert_eq!(
            user_of(
                &auth,
                &headers(&[
                    ("x-chroma-token", "token-a"),
                    ("authorization", "Bearer admin-token")
                ])
            ),
            None
        );
        assert_eq!(
            user_of(
                &auth,
                &headers(&[
                    ("x-chroma-token", "token-a"),
                    ("authorization", "Bearer wrong")
                ])
            ),
            None
        );
        // An `Authorization` that is not `Bearer`, as the Basic of a proxy, is not a key: it is left aside.
        assert_eq!(
            user_of(
                &auth,
                &headers(&[
                    ("x-chroma-token", "token-a"),
                    ("authorization", "Basic dXNlcjpwYXNz")
                ])
            ),
            team_a
        );
        assert_eq!(
            user_of(&auth, &headers(&[("authorization", "Basic dXNlcjpwYXNz")])),
            None
        );
        assert_eq!(
            user_of(&auth, &headers(&[("authorization", "token-a")])),
            None
        );
        assert_eq!(
            user_of(&auth, &headers(&[("authorization", "Bearer wrong")])),
            None
        );
        assert_eq!(user_of(&auth, &HeaderMap::new()), None);
    }

    // With chroma_auth_token_transport_header set, only that header.
    #[test]
    fn with_the_setting_only_the_chosen_header() {
        let bearer = headers(&[("authorization", "Bearer token-a")]);
        let chroma_token = headers(&[("x-chroma-token", "token-a")]);
        let team_a = Some("team_a".to_string());
        let authorization = auth_with(CREDENTIALS, Some("Authorization"));
        assert_eq!(user_of(&authorization, &bearer), team_a);
        assert_eq!(user_of(&authorization, &chroma_token), None);
        assert_eq!(
            user_of(&authorization, &headers(&[("authorization", "token-a")])),
            None
        );
        // The other header is not read at all, so a different key there changes nothing.
        assert_eq!(
            user_of(
                &authorization,
                &headers(&[
                    ("authorization", "Bearer token-a"),
                    ("x-chroma-token", "admin-token")
                ])
            ),
            team_a
        );
        let x_chroma_token = auth_with(CREDENTIALS, Some("X-Chroma-Token"));
        assert_eq!(user_of(&x_chroma_token, &chroma_token), team_a);
        assert_eq!(user_of(&x_chroma_token, &bearer), None);
        assert_eq!(
            user_of(
                &x_chroma_token,
                &headers(&[
                    ("x-chroma-token", "token-a"),
                    ("authorization", "Bearer admin-token")
                ])
            ),
            team_a
        );
    }

    // The checks of the Python server on the credentials file.
    #[test]
    fn invalid_credentials_are_rejected_at_startup() {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(b"users:\n  - id: a\n    tokens: [same]\n  - id: b\n    tokens: [same]\n")
            .unwrap();
        let mut config = FrontendServerConfig::single_node_default();
        config.server_authn_credentials_file = Some(file.path().to_str().unwrap().to_string());
        assert!(matches!(
            TokenAuthentication::from_config(&config),
            Err(TokenAuthenticationError::TokenInUse(_, _))
        ));
        config.server_authn_credentials = Some("key".to_string());
        assert!(matches!(
            TokenAuthentication::from_config(&config),
            Err(TokenAuthenticationError::Both)
        ));
        config.server_authn_credentials_file = None;
        config.auth_token_transport_header = Some("Cookie".to_string());
        assert!(matches!(
            TokenAuthentication::from_config(&config),
            Err(TokenAuthenticationError::InvalidHeader(_))
        ));
        config.auth_token_transport_header = None;
        let single = TokenAuthentication::from_config(&config).unwrap().unwrap();
        assert_eq!(single.authenticate(&token("key")).unwrap().id, "anonymous");
        config.server_authn_credentials = None;
        assert!(TokenAuthentication::from_config(&config).unwrap().is_none());
    }
}
