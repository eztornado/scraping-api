//! Configuración de la aplicación: acceso por índice sobre `serde_json::Value`
//! (patrón del framework y del proyecto hermano apiv2).

use larust_support::config_env::{app_port_or, env_bool, env_or};
use larust_support::serde_json::{json, Value};

pub fn config() -> Value {
    let mut c = json!({});
    c["app_name"] = json!(env_or("APP_NAME", "Scraping API"));
    c["app_env"] = json!(env_or("APP_ENV", "local"));
    c["app_debug"] = json!(env_bool("APP_DEBUG", false));
    c["app_url"] = json!(env_or("APP_URL", "http://localhost:8000"));
    c["app_port"] = json!(app_port_or(8000));

    // Rate limit por defecto de una clave nueva (req/min).
    c["api_default_rate_limit"] = json!(env_or("API_DEFAULT_RATE_LIMIT", "60")
        .parse::<i64>()
        .unwrap_or(60));

    // Motor Firecrawl self-hosted.
    c["firecrawl_api_url"] =
        json!(env_or("FIRECRAWL_API_URL", "http://firecrawl:3002").trim_end_matches('/'));
    c["firecrawl_api_key"] = json!(env_or("FIRECRAWL_API_KEY", ""));
    c["firecrawl_timeout_secs"] = json!(env_or("FIRECRAWL_TIMEOUT_SECS", "300")
        .parse::<u64>()
        .unwrap_or(300));
    c["firecrawl_crawl_poll_interval_secs"] =
        json!(env_or("FIRECRAWL_CRAWL_POLL_INTERVAL_SECS", "3")
            .parse::<u64>()
            .unwrap_or(3));
    c["firecrawl_crawl_poll_max_secs"] = json!(env_or("FIRECRAWL_CRAWL_POLL_MAX_SECS", "1800")
        .parse::<u64>()
        .unwrap_or(1800));

    // Caché de /api/health (segundos). El endpoint es público y cada visita
    // sin caché cuesta un ping a BD, una sonda al motor y cuatro COUNT(*):
    // 0 desactiva la caché.
    c["health_cache_secs"] = json!(env_or("HEALTH_CACHE_SECS", "10")
        .parse::<u64>()
        .unwrap_or(10));

    // Worker de la cola (scrape_jobs).
    c["worker_poll_secs"] = json!(env_or("WORKER_POLL_SECS", "3").parse::<u64>().unwrap_or(3));
    c["worker_retry_after_secs"] = json!(env_or("WORKER_RETRY_AFTER_SECS", "90")
        .parse::<i64>()
        .unwrap_or(90));
    c["worker_stale_processing_secs"] = json!(env_or("WORKER_STALE_PROCESSING_SECS", "900")
        .parse::<i64>()
        .unwrap_or(900));
    c["worker_max_docs"] = json!(env_or("WORKER_MAX_DOCS", "500")
        .parse::<usize>()
        .unwrap_or(500));
    c
}
