//! Extractor `Input` — equivalente a `$request->all()` del Laravel: acepta
//! JSON, form-urlencoded o body vacío sin rechazar (los controladores validan
//! después). Replica `trimStrings` global: recorta strings.

use larust_support::axum::async_trait;
use larust_support::axum::body::to_bytes;
use larust_support::axum::extract::FromRequest;
use larust_support::axum::extract::Request;
use larust_support::axum::http::header::CONTENT_TYPE;
use larust_support::axum::response::{IntoResponse, Response};
use larust_support::serde_json::{Map, Value};

const MAX_BODY: usize = 32 * 1024 * 1024; // mismo límite que el framework

#[derive(Debug, Clone)]
pub struct Input(pub Map<String, Value>);

#[async_trait]
impl<S: Send + Sync> FromRequest<S> for Input {
    type Rejection = Response;

    async fn from_request(req: Request, _state: &S) -> Result<Self, Self::Rejection> {
        let (parts, body) = req.into_parts();
        let content_type = parts
            .headers
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_ascii_lowercase();

        let bytes = match to_bytes(body, MAX_BODY).await {
            Ok(b) => b,
            Err(_) => return Err(ApiErrorInternal.into_response()),
        };

        let mut map = Map::new();
        let is_json = content_type.contains("json")
            || (!bytes.is_empty() && (bytes[0] == b'{' || bytes[0] == b'['));
        if is_json {
            if let Ok(Value::Object(o)) = serde_json::from_slice::<Value>(&bytes) {
                map = o;
            }
        } else if !bytes.is_empty() {
            for (k, v) in larust_support::validation::form_urlencoded::parse(&bytes) {
                map.insert(k.into_owned(), Value::String(v.into_owned()));
            }
        }

        // trimStrings del Laravel.
        for (_, v) in map.iter_mut() {
            if let Value::String(s) = v {
                *s = s.trim().to_string();
            }
        }
        Ok(Input(map))
    }
}

/// 500 genérico para fallos de lectura de body (la causa va al log del runtime).
struct ApiErrorInternal;
impl IntoResponse for ApiErrorInternal {
    fn into_response(self) -> Response {
        larust_support::axum::http::StatusCode::INTERNAL_SERVER_ERROR.into_response()
    }
}

impl Input {
    pub fn get(&self, key: &str) -> Option<&Value> {
        self.0.get(key).filter(|v| !v.is_null())
    }

    pub fn string(&self, key: &str) -> Option<String> {
        match self.get(key) {
            Some(Value::String(s)) => Some(s.clone()),
            Some(Value::Number(n)) => Some(n.to_string()),
            Some(Value::Bool(b)) => Some(b.to_string()),
            _ => None,
        }
    }

    pub fn i64(&self, key: &str) -> Option<i64> {
        match self.get(key) {
            Some(Value::Number(n)) => n.as_i64(),
            Some(Value::String(s)) => s.parse().ok(),
            _ => None,
        }
    }

    pub fn usize(&self, key: &str) -> Option<usize> {
        self.i64(key).map(|v| v as usize)
    }

    pub fn bool(&self, key: &str) -> Option<bool> {
        match self.get(key) {
            Some(Value::Bool(b)) => Some(*b),
            Some(Value::Number(n)) => n.as_i64().map(|i| i != 0),
            Some(Value::String(s)) => match s.as_str() {
                "1" | "true" | "on" => Some(true),
                "0" | "false" | "" => Some(false),
                _ => None,
            },
            _ => None,
        }
    }

    /// Valor objeto (para el parámetro `options` de las órdenes).
    pub fn object(&self, key: &str) -> Option<Map<String, Value>> {
        match self.get(key) {
            Some(Value::Object(o)) => Some(o.clone()),
            _ => None,
        }
    }

    /// Array de strings (para `formats`, `include_paths`, ...).
    pub fn string_array(&self, key: &str) -> Option<Vec<String>> {
        match self.get(key) {
            Some(Value::Array(a)) => Some(
                a.iter()
                    .filter_map(|v| match v {
                        Value::String(s) => Some(s.clone()),
                        Value::Number(n) => Some(n.to_string()),
                        _ => None,
                    })
                    .collect(),
            ),
            // Un solo valor también se acepta como lista de uno.
            Some(Value::String(s)) => Some(vec![s.clone()]),
            _ => None,
        }
    }

    pub fn has(&self, key: &str) -> bool {
        self.0.contains_key(key)
    }
}
