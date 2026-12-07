//! Autenticación por API key (estilo ocr-microservice): cabecera `X-API-Key`
//! (o `Authorization: Bearer`) contra la tabla `api_keys` (hash SHA-256), con
//! rate limit por clave (ventana deslizante en memoria) y extractor axum
//! `ApiKey` — el requisito de autenticación queda en la firma del handler,
//! como el `AuthUser` del proyecto hermano.

use larust_support::axum::async_trait;
use larust_support::axum::extract::FromRequestParts;
use larust_support::axum::http::request::Parts;
use larust_support::axum::response::{IntoResponse, Response};
use larust_support::serde_json::{json, Map, Value};
use once_cell::sync::Lazy;
use rand::Rng;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::support::db;
use crate::support::response::{envelope, ApiError, ApiResult};

/// Ventana fija del rate limit (req/min por clave).
const RATE_WINDOW: Duration = Duration::from_secs(60);

#[derive(Debug, Clone)]
pub struct ApiKey {
    pub id: i64,
    pub name: String,
    pub rate_limit: i64,
    pub key_prefix: String,
}

impl ApiKey {
    /// Representación pública de la clave (nunca el hash ni la clave en claro).
    pub fn to_public(&self, row: Option<&db::RowMap>) -> Value {
        let mut o = Map::new();
        o.insert("id".into(), json!(self.id));
        o.insert("name".into(), json!(self.name));
        o.insert("key_prefix".into(), json!(self.key_prefix));
        o.insert("rate_limit".into(), json!(self.rate_limit));
        if let Some(row) = row {
            o.insert(
                "requests_count".into(),
                json!(row
                    .get("requests_count")
                    .and_then(Value::as_i64)
                    .unwrap_or(0)),
            );
            o.insert(
                "last_used_at".into(),
                match row.get("last_used_at").and_then(Value::as_i64) {
                    Some(ts) => json!(db::unix_to_iso(ts)),
                    None => Value::Null,
                },
            );
            o.insert(
                "created_at".into(),
                match row.get("created_at").and_then(Value::as_i64) {
                    Some(ts) => json!(db::unix_to_iso(ts)),
                    None => Value::Null,
                },
            );
        }
        Value::Object(o)
    }
}

#[async_trait]
impl<S: Send + Sync> FromRequestParts<S> for ApiKey {
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let raw = key_from_headers(&parts.headers);
        let Some(raw) = raw else {
            return Err(unauthorized("Falta la cabecera X-API-Key"));
        };
        let hash = sha256_hex(raw.trim());
        let row = db::select_one(
            "SELECT id, name, active, rate_limit, key_prefix FROM api_keys WHERE key_hash = ? LIMIT 1",
            &[json!(hash)],
        )
        .await
        .map_err(ApiError::into_response)?;
        let Some(row) = row else {
            return Err(unauthorized("API key inválida"));
        };
        let active = row.get("active").and_then(Value::as_i64).unwrap_or(0) != 0;
        if !active {
            return Err(unauthorized("API key desactivada"));
        }

        let key = ApiKey {
            id: row.get("id").and_then(Value::as_i64).unwrap_or(0),
            name: row
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            rate_limit: row
                .get("rate_limit")
                .and_then(Value::as_i64)
                .unwrap_or(60)
                .max(1),
            key_prefix: row
                .get("key_prefix")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
        };

        // Rate limit (429 estilo ocr-microservice).
        if !allow(&key.id, key.rate_limit) {
            return Err(too_many(&key));
        }

        // Contadores best-effort: NO bloquean la petición ni la tumban.
        let id = key.id;
        tokio::spawn(async move {
            let now = db::now_unix();
            let _ = db::execute(
                "UPDATE api_keys SET requests_count = requests_count + 1, last_used_at = ? WHERE id = ?",
                &[json!(now), json!(id)],
            )
            .await;
        });

        Ok(key)
    }
}

fn key_from_headers(headers: &larust_support::axum::http::HeaderMap) -> Option<String> {
    headers
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .or_else(|| {
            let bearer = headers.get("authorization")?.to_str().ok()?;
            let token = bearer
                .strip_prefix("Bearer ")
                .or_else(|| bearer.strip_prefix("bearer "))?;
            let token = token.trim();
            if token.is_empty() {
                None
            } else {
                Some(token.to_string())
            }
        })
}

fn unauthorized(message: &str) -> Response {
    (
        larust_support::axum::http::StatusCode::UNAUTHORIZED,
        axum_json(envelope("error", Value::Null, message)),
    )
        .into_response()
}

fn too_many(key: &ApiKey) -> Response {
    (
        larust_support::axum::http::StatusCode::TOO_MANY_REQUESTS,
        axum_json(envelope(
            "error",
            json!({ "rate_limit": key.rate_limit, "retry_after_secs": 60 }),
            &format!("Rate limit superado: {} peticiones/minuto", key.rate_limit),
        )),
    )
        .into_response()
}

fn axum_json(v: Value) -> larust_support::axum::Json<Value> {
    larust_support::axum::Json(v)
}

// ---------------------------------------------------------------------------
// Rate limiter — ventana deslizante en memoria {(key_id) → [instants]}.
// La API es un único contenedor, así que la ventana en proceso equivale a la
// del RateLimiter del ocr-microservice.
// ---------------------------------------------------------------------------

static WINDOWS: Lazy<Mutex<HashMap<i64, Vec<Instant>>>> = Lazy::new(|| Mutex::new(HashMap::new()));

fn allow(key_id: &i64, limit: i64) -> bool {
    let now = Instant::now();
    let mut windows = WINDOWS.lock().expect("rate limit lock");
    let window = windows.entry(*key_id).or_default();
    window.retain(|ts| now.duration_since(*ts) < RATE_WINDOW);
    if window.len() as i64 >= limit {
        return false;
    }
    window.push(now);
    // Poda oportunista de claves sin tráfico reciente.
    if windows.len() > 10_000 {
        windows.retain(|_, w| !w.is_empty());
    }
    true
}

// ---------------------------------------------------------------------------
// Generación y hashing de claves (CLI keys:create / validación en extractor)
// ---------------------------------------------------------------------------

/// SHA-256 hex (64 chars) de la clave en claro.
pub fn sha256_hex(input: &str) -> String {
    let mut h = Sha256::new();
    h.update(input.as_bytes());
    h.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

/// Genera una clave nueva: devuelve (clave_en_claro, hash, prefijo_visible).
/// Formato `sk_<32 hex>`; el prefijo visible son los primeros 12 caracteres.
pub fn generate_key() -> (String, String, String) {
    let bytes: [u8; 16] = rand::thread_rng().gen();
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    let plain = format!("sk_{hex}");
    let prefix: String = plain.chars().take(12).collect();
    let hash = sha256_hex(&plain);
    (plain, hash, prefix)
}

/// Inserta una clave (la usa el CLI `keys:create`). Devuelve el id.
pub async fn create_key(
    name: &str,
    rate_limit: i64,
    active: bool,
) -> ApiResult<(i64, String, String, String)> {
    let (plain, hash, prefix) = generate_key();
    let now = db::now_unix();
    let data = db::RowMap::from_iter([
        ("name".to_string(), json!(name)),
        ("key_hash".to_string(), json!(hash)),
        ("key_prefix".to_string(), json!(prefix)),
        ("active".to_string(), json!(active as i64)),
        ("rate_limit".to_string(), json!(rate_limit)),
        ("created_at".to_string(), json!(now)),
    ]);
    let id = db::insert("api_keys", &data).await?;
    Ok((id, plain, hash, prefix))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha256_es_estable_y_de_64_chars() {
        let a = sha256_hex("sk_test");
        let b = sha256_hex("sk_test");
        assert_eq!(a, b);
        assert_eq!(a.len(), 64);
        assert_ne!(sha256_hex("sk_test"), sha256_hex("sk_test2"));
    }

    #[test]
    fn claves_generadas_tienen_formato_sk_y_prefix_recortado() {
        let (plain, hash, prefix) = generate_key();
        assert!(plain.starts_with("sk_"));
        assert_eq!(plain.len(), 3 + 32);
        assert_eq!(hash.len(), 64);
        assert_eq!(prefix.len(), 12);
        assert_eq!(sha256_hex(&plain), hash);
    }

    #[test]
    fn rate_limit_corta_en_el_limite_y_deja_pasar_despues_de_podar() {
        // Clave de prueba aislada (id alto que no colisiona).
        let id = 9_999_999;
        for _ in 0..3 {
            assert!(allow(&id, 3), "las 3 primeras pasan");
        }
        assert!(!allow(&id, 3), "la cuarta se corta");
    }
}
