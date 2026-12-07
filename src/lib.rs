//! scraping-api — Microservicio REST de scraping (Larust 0.10, Rust).
//!
//! Estructura estilo Laravel montada sobre módulos Cargo con `#[path]`:
//! `config/`, `routes/`, `app/{Support,Http,Jobs,Services,Models}`.
//!
//! Recibe órdenes de scraping (scrape/crawl/map) de usuarios autenticados por
//! API key, las encola en MySQL (`scrape_jobs`) y un worker (`queue:work`)
//! las procesa contra un motor Firecrawl self-hosted, devolviendo SIEMPRE el
//! envoltorio estandarizado `{"status","data","message"}`.

#[path = "../config/mod.rs"]
pub mod config;
#[path = "../app/Http/Controllers/mod.rs"]
pub mod controllers;
#[path = "../app/Jobs/mod.rs"]
pub mod jobs;
#[path = "../app/Http/Middleware/mod.rs"]
pub mod middleware;
#[path = "../app/Models/mod.rs"]
pub mod models;
#[path = "../routes/mod.rs"]
pub mod routes;
#[path = "../app/Services/mod.rs"]
pub mod services;
#[path = "../app/Support/mod.rs"]
pub mod support;

use larust_core::{resolve_app_root, AppError, AppPaths, Application};
use std::sync::OnceLock;

static PATHS: OnceLock<AppPaths> = OnceLock::new();

pub fn paths() -> &'static AppPaths {
    PATHS.get_or_init(|| AppPaths::new(resolve_app_root(env!("CARGO_MANIFEST_DIR"))))
}

pub fn root_dir() -> std::path::PathBuf {
    resolve_app_root(env!("CARGO_MANIFEST_DIR")).into()
}

/// Configuración de la aplicación (la misma función que pasa el framework).
pub fn application() -> Result<Application, AppError> {
    Application::at_root(root_dir(), config::app::config)
}

pub fn port() -> u16 {
    config::app::config()["app_port"]
        .as_u64()
        .map(|p| p as u16)
        .unwrap_or(8000)
}

/// Pool MySQL propio del microservicio.
pub async fn connect_database() -> Result<(), AppError> {
    let url = config::database::connection_url()?;
    support::db::connect(&url)
        .await
        .map_err(|e| AppError::Internal(Box::new(e)))
}

/// Router completo: API bajo el prefijo (`/api`) + raíz informativa.
pub fn router(app: &Application) -> larust_http::Router {
    let api = routes::api::routes();
    routes::web::routes().merge(&app.config().api_prefix, api)
}

/// Sirve la API. `Application::serve()` de larust-core 0.10 bindea a
/// 127.0.0.1 HARDCODEADO, inalcanzable desde fuera de un contenedor (mismo
/// problema documentado en el proyecto hermano): replicamos su pipeline
/// (health /up, cabeceras de seguridad, contexto de log, 404 JSON) sobre un
/// listener que respeta APP_HOST (0.0.0.0 en Docker) y APP_PORT.
pub async fn serve() -> Result<(), AppError> {
    let app = application()?;
    let route = router(&app);
    connect_database().await?;
    // Tablas propias (idempotente): el contenedor arranca sin paso de migración.
    support::db::ensure_tables().await.map_err(AppError::from)?;

    let axum_router = route
        .into_axum_router()
        .route(
            "/*rest",
            larust_support::axum::routing::any(fallback_not_found),
        )
        .route("/up", larust_support::axum::routing::get(health_up))
        .layer(larust_support::axum::middleware::from_fn(
            support::logging::request_context,
        ))
        .layer(larust_support::axum::middleware::from_fn(security_headers));

    let host = std::env::var("APP_HOST").unwrap_or_else(|_| "127.0.0.1".into());
    let addr = format!("{host}:{}", port());
    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .map_err(|e| AppError::Internal(Box::new(e)))?;
    tracing::info!(%addr, app = "scraping-api", "starting server");
    larust_support::axum::serve(listener, axum_router)
        .await
        .map_err(|e| AppError::Internal(Box::new(e)))
}

/// Health `/up` — réplica byte del handler del framework (página HTML mínima,
/// 200 + no-store) para que el proxy compruebe lo mismo que con el framework.
async fn health_up() -> larust_support::axum::response::Response {
    use larust_support::axum::http::{header, StatusCode};
    use larust_support::axum::response::IntoResponse;
    let html = r#"<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Application</title>
  <style>
    :root { color-scheme: light dark; font-family: ui-sans-serif, system-ui, -apple-system, "Segoe UI", sans-serif; }
    body { margin: 0; min-height: 100vh; display: grid; place-items: center; background: #f3f4f6; color: #111827; }
    main { width: min(36rem, calc(100% - 3rem)); padding: 1.5rem; }
    article { display: flex; gap: 1.25rem; align-items: flex-start; padding: 1.5rem; border-radius: .75rem; background: #fff; box-shadow: 0 20px 45px rgb(17 24 39 / .15); }
    .status { position: relative; flex: 0 0 auto; width: .75rem; height: .75rem; margin-top: .38rem; border-radius: 999px; background: #4ade80; }
    .status::before { content: ""; position: absolute; inset: 0; border-radius: inherit; background: #4ade80; animation: pulse 1.5s ease-out infinite; }
    h1 { margin: 0; font-size: 1.25rem; }
    p { margin: .5rem 0 0; color: #6b7280; font-size: .875rem; }
    @keyframes pulse { from { transform: scale(1); opacity: .8; } to { transform: scale(2.4); opacity: 0; } }
    @media (prefers-color-scheme: dark) { body { background: #111827; color: #f9fafb; } article { background: #1f2937; } p { color: #9ca3af; } }
    @media (prefers-reduced-motion: reduce) { .status::before { animation: none; } }
  </style>
</head>
<body>
  <main>
    <article role="status" aria-live="polite">
      <span class="status" aria-hidden="true"></span>
      <div>
        <h1>Application up</h1>
        <p>HTTP request received. Response rendered in <span id="response-time">--</span>.</p>
      </div>
    </article>
  </main>
  <script>
    const responseTime = document.getElementById('response-time');
    responseTime.textContent = `${Math.max(0, Math.round(performance.now()))}ms`;
  </script>
</body>
</html>"#;
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "text/html; charset=utf-8"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        html,
    )
        .into_response()
}

/// Cabeceras de seguridad del framework: nosniff SIEMPRE; referrer-policy y
/// x-frame-options solo si la respuesta no las trae.
async fn security_headers(
    req: larust_support::axum::extract::Request,
    next: larust_support::axum::middleware::Next,
) -> larust_support::axum::response::Response {
    use larust_support::axum::http::HeaderValue;
    let mut res = next.run(req).await;
    let h = res.headers_mut();
    h.insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
    if !h.contains_key("referrer-policy") {
        h.insert(
            "referrer-policy",
            HeaderValue::from_static("strict-origin-when-cross-origin"),
        );
    }
    if !h.contains_key("x-frame-options") {
        h.insert("x-frame-options", HeaderValue::from_static("DENY"));
    }
    res
}

/// Fallback 404 JSON del contrato (axum exige handler async).
async fn fallback_not_found() -> larust_support::axum::response::Response {
    support::response::route_not_found()
}

/// Inicialización del logging estilo Laravel (canal por `LOG_CHANNEL`,
/// formato Monolog). Se llama desde `main.rs` DESPUÉS de cargar el `.env`.
pub fn init_tracing() {
    support::logging::init();
}
