//! Conexión MySQL propia del microservicio (tablas `api_keys` y `scrape_jobs`).
//! El esquema lo gestiona ESTE proyecto (comando `migrate`), no hay Laravel
//! compartido como en el proyecto hermano.

use larust_support::config_env::env_or;
use larust_support::orm::{ConnectionConfig, DatabaseConnections, Driver};
use std::collections::HashMap;

pub fn config() -> DatabaseConnections {
    let mut connections = HashMap::new();
    connections.insert(
        "mysql".to_string(),
        ConnectionConfig {
            driver: Driver::MySql,
            host: env_or("DB_HOST", "127.0.0.1"),
            port: env_or("DB_PORT", "3306").parse().unwrap_or(3306),
            database: env_or("DB_DATABASE", "scraping"),
            username: env_or("DB_USERNAME", "scraping"),
            password: env_or("DB_PASSWORD", ""),
            charset: env_or("DB_CHARSET", "utf8mb4"),
        },
    );
    // La capa de datos es MySQL/MariaDB nativa (sqlx::MySql): el claim
    // optimista de la cola exige locking concurrente fiable. No hay driver
    // sqlite en la configuración (el feature queda compilado por el framework,
    // inerte aquí).
    DatabaseConnections {
        default: env_or("DB_CONNECTION", "mysql"),
        connections,
    }
}

pub fn connection_url() -> Result<String, larust_core::AppError> {
    config().default_connection_url()
}
