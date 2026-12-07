//! `GET /api/health` — estado del servicio: BD, motor Firecrawl y cola.
//! Público (sin API key): es la sonda que usan balanceador y monitorización.
//! 200 si la BD responde; 503 si no (el motor caído se reporta pero no tumba
//! el servicio: los jobs quedan encolados hasta que vuelva).

use larust_support::serde_json::{json, Value};

use crate::config::app::config;
use crate::services::firecrawl;
use crate::support::db;
use crate::support::response::{envelope, respond, success};

/// `GET /api/health`
pub async fn health() -> larust_support::axum::response::Response {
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

    if db_ok {
        success(data)
    } else {
        respond(
            larust_support::axum::http::StatusCode::SERVICE_UNAVAILABLE,
            envelope("error", data, "Base de datos no disponible"),
        )
    }
}
