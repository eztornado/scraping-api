//! CLI de la aplicación — equivalente mínimo de `php artisan`:
//!
//! - `serve` (default): arranca la API (APP_HOST/APP_PORT).
//! - `migrate` / `migrate:fresh`: crea/recrea las tablas propias.
//! - `queue:work [--once]`: worker de la cola de órdenes de scraping.
//! - `keys:create|list|revoke|activate|delete`: gestión de API keys.
//! - `route:list`: rutas registradas.

use larust_support::serde_json::Value;
use scraping_api::{config, jobs, support};

#[tokio::main]
async fn main() -> Result<(), larust_core::AppError> {
    // El framework carga .env al construir Application, pero los comandos de
    // CLI corren antes: cargarlo aquí primero (patrón del proyecto hermano).
    let _ = dotenvy::from_path(scraping_api::paths().env());
    scraping_api::init_tracing();

    match std::env::args().nth(1).as_deref() {
        None | Some("serve") => scraping_api::serve().await,
        Some("route:list") => route_list().await,
        Some("migrate") => migrate(false).await,
        Some("migrate:fresh") => migrate(true).await,
        Some("queue:work") => queue_work().await,
        Some("keys:create") => keys_create().await,
        Some("keys:list") => keys_list().await,
        Some("keys:revoke") => keys_set_active(0).await,
        Some("keys:activate") => keys_set_active(1).await,
        Some("keys:delete") => keys_delete().await,
        Some(other) => {
            eprintln!("Comando desconocido: {other}");
            eprintln!(
                "Comandos disponibles: serve | route:list | migrate | migrate:fresh | \
                 queue:work [--once] | keys:create <nombre> [--rate-limit=N] [--inactive] | \
                 keys:list | keys:revoke <id> | keys:activate <id> | keys:delete <id>"
            );
            Ok(())
        }
    }
}

async fn route_list() -> Result<(), larust_core::AppError> {
    let app = scraping_api::application()?;
    let router = scraping_api::router(&app);
    let mut count = 0;
    for info in router.routes() {
        println!(
            "{:<6} {:<30} {}",
            info.method,
            format!("/api{}", info.path),
            info.name.clone().unwrap_or_default()
        );
        count += 1;
    }
    println!("\n{count} rutas registradas");
    Ok(())
}

async fn migrate(fresh: bool) -> Result<(), larust_core::AppError> {
    scraping_api::connect_database().await?;
    if fresh {
        support::db::fresh_tables()
            .await
            .map_err(larust_core::AppError::from)?;
        println!("Tablas recreadas (scrape_jobs, api_keys)");
    } else {
        support::db::ensure_tables()
            .await
            .map_err(larust_core::AppError::from)?;
        println!("Tablas verificadas (scrape_jobs, api_keys)");
    }
    Ok(())
}

/// Worker de la cola: `queue:work` corre indefinido; `queue:work --once`
/// procesa un solo job (útil para pruebas/evidencia).
async fn queue_work() -> Result<(), larust_core::AppError> {
    let once = std::env::args().any(|a| a == "--once");
    scraping_api::connect_database().await?;
    support::db::ensure_tables()
        .await
        .map_err(larust_core::AppError::from)?;
    if once {
        let processed = jobs::run_once()
            .await
            .map_err(larust_core::AppError::from)?;
        println!(
            "{}",
            if processed {
                "1 job procesado"
            } else {
                "cola vacía"
            }
        );
    } else {
        jobs::run_loop()
            .await
            .map_err(larust_core::AppError::from)?;
    }
    Ok(())
}

/// `keys:create <nombre> [--rate-limit=N] [--inactive]` — crea una API key y
/// imprime la clave EN CLARO una sola vez (solo se guarda el SHA-256).
async fn keys_create() -> Result<(), larust_core::AppError> {
    let args: Vec<String> = std::env::args().skip(2).collect();
    let name = args.iter().find(|a| !a.starts_with("--")).cloned();
    let Some(name) = name else {
        eprintln!("Uso: keys:create <nombre> [--rate-limit=N] [--inactive]");
        std::process::exit(2);
    };
    let mut rate_limit = config::app::config()["api_default_rate_limit"]
        .as_i64()
        .unwrap_or(60);
    let mut active = true;
    for arg in &args {
        if let Some(v) = arg.strip_prefix("--rate-limit=") {
            match v.parse::<i64>() {
                Ok(v) if (1..=100_000).contains(&v) => rate_limit = v,
                _ => {
                    eprintln!("--rate-limit debe ser un entero entre 1 y 100000");
                    std::process::exit(2);
                }
            }
        }
        if arg == "--inactive" {
            active = false;
        }
    }

    scraping_api::connect_database().await?;
    support::db::ensure_tables()
        .await
        .map_err(larust_core::AppError::from)?;
    let (id, plain, _hash, prefix) = support::auth::create_key(&name, rate_limit, active)
        .await
        .map_err(larust_core::AppError::from)?;
    println!("{plain}");
    eprintln!(
        "API key #{id} «{name}» creada (prefijo {prefix}, rate limit {rate_limit}/min, {}). \
         La clave completa NO volverá a mostrarse: solo se guarda su SHA-256.",
        if active { "activa" } else { "inactiva" }
    );
    Ok(())
}

/// `keys:list` — claves registradas (nunca hashes completos ni claves).
async fn keys_list() -> Result<(), larust_core::AppError> {
    scraping_api::connect_database().await?;
    support::db::ensure_tables()
        .await
        .map_err(larust_core::AppError::from)?;
    let rows = support::db::select(
        "SELECT id, name, key_prefix, active, rate_limit, requests_count, created_at \
         FROM api_keys ORDER BY id",
        &[],
    )
    .await
    .map_err(larust_core::AppError::from)?;
    println!(
        "{:<5} {:<24} {:<14} {:<8} {:<8} {:<10} CREADA",
        "ID", "NOMBRE", "PREFIJO", "ACTIVA", "RPM", "REQUESTS"
    );
    for row in rows {
        let created = row
            .get("created_at")
            .and_then(Value::as_i64)
            .map(support::db::unix_to_iso)
            .unwrap_or_default();
        println!(
            "{:<5} {:<24} {:<14} {:<8} {:<8} {:<10} {}",
            row.get("id").and_then(Value::as_i64).unwrap_or(0),
            row.get("name").and_then(Value::as_str).unwrap_or(""),
            row.get("key_prefix").and_then(Value::as_str).unwrap_or(""),
            match row.get("active").and_then(Value::as_i64).unwrap_or(0) {
                0 => "no",
                _ => "sí",
            },
            row.get("rate_limit").and_then(Value::as_i64).unwrap_or(0),
            row.get("requests_count")
                .and_then(Value::as_i64)
                .unwrap_or(0),
            created,
        );
    }
    Ok(())
}

/// `keys:revoke <id>` / `keys:activate <id>`.
async fn keys_set_active(active: i64) -> Result<(), larust_core::AppError> {
    let Some(id) = std::env::args().nth(2).and_then(|a| a.parse::<i64>().ok()) else {
        eprintln!(
            "Uso: keys:{} <id>",
            if active == 1 { "activate" } else { "revoke" }
        );
        std::process::exit(2);
    };
    scraping_api::connect_database().await?;
    support::db::ensure_tables()
        .await
        .map_err(larust_core::AppError::from)?;
    let affected = support::db::execute(
        "UPDATE api_keys SET active = ?, updated_at = ? WHERE id = ?",
        &[
            Value::from(active),
            Value::from(support::db::now_unix()),
            Value::from(id),
        ],
    )
    .await
    .map_err(larust_core::AppError::from)?;
    if affected == 0 {
        eprintln!("API key #{id} no encontrada");
        std::process::exit(1);
    }
    println!(
        "API key #{id} {}",
        if active == 1 { "activada" } else { "revocada" }
    );
    Ok(())
}

/// `keys:delete <id>` — borrado definitivo de la fila.
async fn keys_delete() -> Result<(), larust_core::AppError> {
    let Some(id) = std::env::args().nth(2).and_then(|a| a.parse::<i64>().ok()) else {
        eprintln!("Uso: keys:delete <id>");
        std::process::exit(2);
    };
    scraping_api::connect_database().await?;
    support::db::ensure_tables()
        .await
        .map_err(larust_core::AppError::from)?;
    let affected = support::db::execute("DELETE FROM api_keys WHERE id = ?", &[Value::from(id)])
        .await
        .map_err(larust_core::AppError::from)?;
    if affected == 0 {
        eprintln!("API key #{id} no encontrada");
        std::process::exit(1);
    }
    println!("API key #{id} eliminada");
    Ok(())
}
