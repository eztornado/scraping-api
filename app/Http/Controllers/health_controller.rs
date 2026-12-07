//! `GET /api/health` — estado del servicio: BD, motor Firecrawl y cola.
//! Público (sin API key): es la sonda que usan balanceador y monitorización.
//! 200 si la BD responde; 503 si no (el motor caído se reporta pero no tumba
//! el servicio: los jobs quedan encolados hasta que vuelva).
//!
//! El resultado se CACHEA `HEALTH_CACHE_SECS` (10 por defecto, 0 desactiva):
//! sin caché, cualquiera amplificaría una petición barata en un ping a BD,
//! una sonda HTTP al motor (timeout de hasta 300s) y cuatro COUNT(*) hasta
//! agotar el pool.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use larust_support::serde_json::{json, Value};
use once_cell::sync::Lazy;

use crate::config::app::config;
use crate::services::firecrawl;
use crate::support::db;
use crate::support::response::{envelope, respond, success};

/// (instante de cálculo, data, db_ok) del último `/api/health` real.
static CACHE: Lazy<Mutex<Option<(Instant, Value, bool)>>> = Lazy::new(|| Mutex::new(None));

/// `GET /api/health`
pub async fn health() -> larust_support::axum::response::Response {
    let ttl = config()["health_cache_secs"].as_u64().unwrap_or(10);
    if ttl > 0 {
        if let Some((at, data, db_ok)) = CACHE.lock().ok().and_then(|c| c.clone()) {
            if at.elapsed() < Duration::from_secs(ttl) {
                return health_response(&data, db_ok);
            }
        }
    }

    let cfg = config();
    let db_ok = db::ping().await.is_ok();
    let firecrawl_ok = match firecrawl::client() {
        Ok(client) => client.reachable().await,
        Err(_) => false,
    };
    let queue = if db_ok {
        json!({
            "queued": db::count("scrape_jobs", Some("status = 'queued'"), &[]).await.unwrap_or(-1),
            "processing": db::count("scrape_jobs", Some("status = 'processing'"), &[]).await.unwrap_or(-1),
            "completed": db::count("scrape_jobs", Some("status = 'completed'"), &[]).await.unwrap_or(-1),
            "failed": db::count("scrape_jobs", Some("status = 'failed'"), &[]).await.unwrap_or(-1),
        })
    } else {
        Value::Null
    };

    let pool = db::pool_stats();
    let data = json!({
        "app": cfg["app_name"],
        "version": env!("CARGO_PKG_VERSION"),
        "database": { "ok": db_ok, "pool_size": pool.map(|p| p.0).unwrap_or(0), "pool_idle": pool.map(|p| p.1).unwrap_or(0) },
        "firecrawl": { "ok": firecrawl_ok, "url": cfg["firecrawl_api_url"] },
        "queue": queue,
    });

    if let Ok(mut cache) = CACHE.lock() {
        *cache = Some((Instant::now(), data.clone(), db_ok));
    }
    health_response(&data, db_ok)
}

/// Construye la respuesta (200/503) a partir de la data ya calculada.
fn health_response(data: &Value, db_ok: bool) -> larust_support::axum::response::Response {
    if db_ok {
        success(data.clone())
    } else {
        respond(
            larust_support::axum::http::StatusCode::SERVICE_UNAVAILABLE,
            envelope("error", data.clone(), "Base de datos no disponible"),
        )
    }
}
