//! Envoltorio de respuesta estandarizado — TODOS los endpoints responden
//! `{"status":"success|error","data":{...},"message":""}` (contrato ResultObject
//! del proyecto hermano), con el orden de claves fijo (serde_json preserve_order).

use larust_support::axum::http::StatusCode;
use larust_support::axum::response::{IntoResponse, Response};
use larust_support::axum::Json;
use larust_support::serde_json::{json, Map, Value};

use crate::support::logging;

pub type ApiResult<T> = Result<T, ApiError>;

/// Envoltorio común — orden de claves idéntico en toda la API.
pub fn envelope(status: &str, data: Value, message: &str) -> Value {
    let mut o = Map::new();
    o.insert("status".into(), json!(status));
    o.insert("data".into(), data);
    o.insert("message".into(), json!(message));
    Value::Object(o)
}

pub fn respond(status: StatusCode, body: Value) -> Response {
    (status, Json(body)).into_response()
}

/// `{"status":"success","data":{...},"message":""}` con 200.
pub fn success(data: Value) -> Response {
    respond(StatusCode::OK, envelope("success", data, ""))
}

/// `{"status":"success","data":{...},"message":"..."}` con 200 (creaciones).
pub fn success_message(data: Value, message: &str) -> Response {
    respond(StatusCode::OK, envelope("success", data, message))
}

// ---------------------------------------------------------------------------
// Errores — siempre con el mismo envoltorio y un reporte al log estilo
// Laravel: 5xx → ERROR, 4xx de negocio → WARN, 401/429 en silencio (dontReport).
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct ApiError {
    pub status: StatusCode,
    pub message: String,
    /// Causa raíz de infraestructura (sqlx, reqwest, serialización): solo va al
    /// log, el cuerpo 500 del contrato no cambia.
    pub cause: Option<String>,
}

impl ApiError {
    pub fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
            cause: None,
        }
    }

    pub fn with_cause(mut self, cause: impl Into<String>) -> Self {
        self.cause = Some(cause.into());
        self
    }

    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, message)
    }

    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self::new(StatusCode::UNAUTHORIZED, message)
    }

    pub fn forbidden(message: impl Into<String>) -> Self {
        Self::new(StatusCode::FORBIDDEN, message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, message)
    }

    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, message)
    }

    pub fn unprocessable(message: impl Into<String>) -> Self {
        Self::new(StatusCode::UNPROCESSABLE_ENTITY, message)
    }

    pub fn too_many(message: impl Into<String>) -> Self {
        Self::new(StatusCode::TOO_MANY_REQUESTS, message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, message)
    }

    pub fn custom(status: StatusCode, message: impl Into<String>) -> Self {
        Self::new(status, message)
    }
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for ApiError {}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let code = self.status.as_u16();
        if self.status.is_server_error() {
            let what = self.cause.unwrap_or_else(|| self.message.clone());
            logging::log_error(what, json!({ "status": code }));
        } else if !matches!(code, 401 | 429) {
            // 401 (auth) y 429 (throttling) = dontReport del Laravel.
            logging::log_warn(self.message.clone(), json!({ "status": code }));
        }
        respond(
            code_status(code),
            envelope("error", Value::Null, &self.message),
        )
    }
}

fn code_status(code: u16) -> StatusCode {
    StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
}

impl From<sqlx::Error> for ApiError {
    fn from(source: sqlx::Error) -> Self {
        Self {
            cause: Some(source.to_string()),
            ..Self::internal("Error interno del servidor")
        }
    }
}

impl From<larust_core::AppError> for ApiError {
    fn from(source: larust_core::AppError) -> Self {
        Self {
            cause: Some(source.to_string()),
            ..Self::internal("Error interno del servidor")
        }
    }
}

/// Conversión inversa para los comandos de CLI (`main.rs`), que trabajan con
/// `AppError` y no con respuestas HTTP.
impl From<ApiError> for larust_core::AppError {
    fn from(error: ApiError) -> Self {
        let what = error.cause.unwrap_or_else(|| error.message.clone());
        larust_core::AppError::Internal(Box::new(std::io::Error::other(what)))
    }
}

impl From<serde_json::Error> for ApiError {
    fn from(source: serde_json::Error) -> Self {
        Self::unprocessable(source.to_string())
    }
}

impl From<reqwest::Error> for ApiError {
    fn from(source: reqwest::Error) -> Self {
        Self {
            cause: Some(source.to_string()),
            ..Self::internal("Error del motor de scraping")
        }
    }
}

/// Errores de validación estilo Laravel (422):
/// `{"status":"error","data":{"campo":["msg"]},"message":"Datos inválidos"}`.
pub fn validation_error(errors: Vec<(String, String)>) -> Response {
    let mut map = Map::new();
    for (field, message) in errors {
        match map.get_mut(&field).and_then(Value::as_array_mut) {
            Some(messages) => messages.push(Value::String(message)),
            None => {
                map.insert(field, json!([message]));
            }
        }
    }
    respond(
        StatusCode::UNPROCESSABLE_ENTITY,
        envelope("error", Value::Object(map), "Datos inválidos"),
    )
}

/// 404 JSON del contrato (rutas no registradas y recursos inexistents).
pub fn route_not_found() -> Response {
    respond(
        StatusCode::NOT_FOUND,
        envelope("error", Value::Null, "Ruta no encontrada"),
    )
}
