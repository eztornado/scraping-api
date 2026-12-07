//! Rutas web mínimas: la API vive bajo el prefijo `/api` (routes/api.rs) y
//! `Application` añade `/up` y el estático. No hay vistas; el fallback 404
//! JSON del contrato lo monta `lib.rs`.
use larust_http::Route;

pub fn routes() -> larust_http::Router {
    Route::get("/", root)
}

/// `GET /` — tarjeta de identificación del servicio (JSON, sin envoltorio:
/// no es una respuesta de negocio).
async fn root() -> larust_support::axum::response::Response {
    use larust_support::axum::response::IntoResponse;
    use larust_support::serde_json::json;
    (
        larust_support::axum::http::StatusCode::OK,
        larust_support::axum::Json(json!({
            "service": "scraping-api",
            "version": env!("CARGO_PKG_VERSION"),
            "docs": "/api/health",
        })),
    )
        .into_response()
}
