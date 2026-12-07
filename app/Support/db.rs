//! Acceso a datos sobre un pool MySQL/MariaDB nativo (sqlx::MySql) con filas
//! `RowMap` (JSON dinámico), igual que el proyecto hermano apiv2. Sin ORM
//! tipado: el esquema es pequeño (api_keys, scrape_jobs) y las consultas van
//! escritas a mano con binds `?`.
//!
//! GOTCHA heredado: `LAST_INSERT_ID()` es por-conexión, así que el INSERT y el
//! SELECT LAST_INSERT_ID() comparten UNA conexión del pool.

use crate::support::response::{ApiError, ApiResult};
use larust_support::serde_json::{Map, Value};
use sqlx::mysql::{MySqlArguments, MySqlPool, MySqlPoolOptions, MySqlRow};
use sqlx::{Column, Row, TypeInfo};
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

static POOL: OnceLock<MySqlPool> = OnceLock::new();

pub async fn connect(url: &str) -> Result<(), sqlx::Error> {
    let p = MySqlPoolOptions::new()
        .max_connections(10)
        .connect(url)
        .await?;
    let _ = POOL.set(p);
    Ok(())
}

/// Estadísticas del pool para `/api/health` (`None` si aún no se conectó).
pub fn pool_stats() -> Option<(u32, u32)> {
    POOL.get().map(|p| (p.size(), p.num_idle() as u32))
}

fn pool() -> Result<&'static MySqlPool, ApiError> {
    POOL.get().ok_or_else(|| {
        ApiError::custom(
            larust_support::axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            "pool de BD no inicializado",
        )
    })
}

pub type RowMap = Map<String, Value>;

// ---------------------------------------------------------------------------
// Consultas
// ---------------------------------------------------------------------------

pub async fn select(sql: &str, binds: &[Value]) -> ApiResult<Vec<RowMap>> {
    let db = pool()?;
    let mut q = sqlx::query(sql);
    for b in binds {
        q = bind_value(q, b);
    }
    let rows = q.fetch_all(db).await.map_err(ApiError::from)?;
    Ok(rows.iter().map(decode_row).collect())
}

pub async fn select_one(sql: &str, binds: &[Value]) -> ApiResult<Option<RowMap>> {
    let db = pool()?;
    let mut q = sqlx::query(sql);
    for b in binds {
        q = bind_value(q, b);
    }
    let row = q.fetch_optional(db).await.map_err(ApiError::from)?;
    Ok(row.map(|r| decode_row(&r)))
}

pub async fn scalar_i64(sql: &str, binds: &[Value]) -> ApiResult<i64> {
    let db = pool()?;
    let mut q = sqlx::query(sql);
    for b in binds {
        q = bind_value(q, b);
    }
    let row = q.fetch_one(db).await.map_err(ApiError::from)?;
    // Tolerante al tipo real del escalar (BIGINT/INT/NEWDECIMAL como string...).
    Ok(row
        .try_get::<i64, _>(0)
        .or_else(|_| row.try_get::<u64, _>(0).map(|v| v as i64))
        .or_else(|_| row.try_get::<i32, _>(0).map(|v| v as i64))
        .or_else(|_| row.try_get::<f64, _>(0).map(|v| v as i64))
        .or_else(|_| {
            row.try_get::<String, _>(0)
                .ok()
                .and_then(|s| s.trim().parse::<i64>().ok())
                .ok_or(sqlx::Error::ColumnNotFound("parse".into()))
        })
        .unwrap_or(0))
}

pub async fn execute(sql: &str, binds: &[Value]) -> ApiResult<u64> {
    let db = pool()?;
    let mut q = sqlx::query(sql);
    for b in binds {
        q = bind_value(q, b);
    }
    let res = q.execute(db).await.map_err(ApiError::from)?;
    Ok(res.rows_affected())
}

/// INSERT con introspección de columnas: descarta claves que no existen en la
/// tabla y devuelve el id autoincremental (comparte conexión con el
/// LAST_INSERT_ID, ver GOTCHA arriba).
pub async fn insert(table: &str, data: &RowMap) -> ApiResult<i64> {
    let cols = columns(table).await?;
    let mut names: Vec<&String> = data.keys().collect();
    names.retain(|k| cols.iter().any(|c| c == *k));
    if names.is_empty() {
        return Err(ApiError::bad_request(format!(
            "no hay columnas válidas para insertar en {table}"
        )));
    }
    names.sort(); // SQL determinista
    let cols_sql = names
        .iter()
        .map(|c| quote_ident(c))
        .collect::<Vec<_>>()
        .join(", ");
    let placeholders = vec!["?"; names.len()].join(", ");
    let sql = format!(
        "INSERT INTO {} ({cols_sql}) VALUES ({placeholders})",
        quote_ident(table)
    );
    let binds: Vec<Value> = names
        .iter()
        .map(|k| data.get(*k).cloned().unwrap_or(Value::Null))
        .collect();

    let db = pool()?;
    let mut conn = db.acquire().await.map_err(ApiError::from)?;
    let mut q = sqlx::query(&sql);
    for b in &binds {
        q = bind_value(q, b);
    }
    let res = q.execute(&mut *conn).await.map_err(ApiError::from)?;
    let id = res.last_insert_id();
    if id != 0 {
        return Ok(id as i64);
    }
    let row = sqlx::query("SELECT LAST_INSERT_ID() AS id")
        .fetch_one(&mut *conn)
        .await
        .map_err(ApiError::from)?;
    let id = row
        .try_get::<u64, _>(0)
        .or_else(|_| row.try_get::<i64, _>(0).map(|v| v as u64))
        .unwrap_or(0);
    Ok(id as i64)
}

pub async fn count(table: &str, where_sql: Option<&str>, binds: &[Value]) -> ApiResult<i64> {
    let mut sql = format!("SELECT COUNT(*) FROM {}", quote_ident(table));
    if let Some(w) = where_sql {
        sql.push_str(&format!(" WHERE {w}"));
    }
    scalar_i64(&sql, binds).await
}

/// Ping barato para `/api/health`.
pub async fn ping() -> ApiResult<()> {
    execute("SELECT 1", &[]).await?;
    Ok(())
}

/// Listado de columnas por tabla, CACHEADO por proceso: el esquema propio
/// (api_keys, scrape_jobs) es fijo y `information_schema.columns` en cada
/// insert añadía una ida y vuelta a BD a cada POST y creación de clave. La
/// caché se limpia al reiniciar; `migrate:fresh` recrea el mismo esquema, así
/// que no necesita invalidación en runtime.
static COLUMNS_CACHE: OnceLock<Mutex<HashMap<String, Vec<String>>>> = OnceLock::new();

async fn columns(table: &str) -> ApiResult<Vec<String>> {
    let cache = COLUMNS_CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    if let Ok(guard) = cache.lock() {
        if let Some(cols) = guard.get(table) {
            return Ok(cols.clone());
        }
    }
    let rows = select(
        "SELECT column_name AS name FROM information_schema.columns \
         WHERE table_schema = DATABASE() AND table_name = ? ORDER BY ordinal_position",
        &[json_str(table)],
    )
    .await?;
    let cols: Vec<String> = rows
        .iter()
        .filter_map(|r| r.values().next())
        .filter_map(|v| v.as_str().map(String::from))
        .collect();
    if let Ok(mut guard) = cache.lock() {
        guard.insert(table.to_string(), cols.clone());
    }
    Ok(cols)
}

// ---------------------------------------------------------------------------
// Binding y decodificación
// ---------------------------------------------------------------------------

fn bind_value<'q>(
    q: sqlx::query::Query<'q, sqlx::MySql, MySqlArguments>,
    b: &'q Value,
) -> sqlx::query::Query<'q, sqlx::MySql, MySqlArguments> {
    match b {
        Value::Null => q.bind(Option::<String>::None),
        Value::Bool(v) => q.bind(if *v { 1_i64 } else { 0_i64 }),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                q.bind(i)
            } else if let Some(f) = n.as_f64() {
                q.bind(f)
            } else {
                q.bind(n.to_string())
            }
        }
        Value::String(s) => q.bind(s.clone()),
        Value::Array(_) | Value::Object(_) => q.bind(b.to_string()),
    }
}

fn decode_row(row: &MySqlRow) -> RowMap {
    let mut m = RowMap::new();
    for (i, col) in row.columns().iter().enumerate() {
        let name = col.name().to_string();
        // sqlx nombra "BIGINT UNSIGNED"...: normalizamos.
        let t = col
            .type_info()
            .name()
            .to_ascii_uppercase()
            .replace(" UNSIGNED", "");
        m.insert(name, decode_cell(row, i, &t));
    }
    m
}

fn decode_cell(row: &MySqlRow, i: usize, t: &str) -> Value {
    // Cascada de intentos: cada tipo se prueba en orden y el primero que
    // decodifica gana. Las fechas DATETIME van a "Y-m-d H:i:s" (este proyecto
    // guarda timestamps como INT unix, así que el caso DATETIME es raro).
    macro_rules! tryv {
        ($ty:ty, $to:expr) => {
            if let Ok(v) = row.try_get::<$ty, _>(i) {
                return $to(v);
            }
        };
    }
    match t {
        "DATETIME" | "TIMESTAMP" => {
            tryv!(chrono::NaiveDateTime, |v: chrono::NaiveDateTime| json_str(
                v.format("%Y-%m-%d %H:%M:%S").to_string()
            ));
            tryv!(String, |v: String| json_str(v));
        }
        "TINYINT" => {
            tryv!(i8, |v: i8| Value::from(v as i64));
            tryv!(u8, |v: u8| Value::from(v as i64));
            tryv!(i64, |v: i64| Value::from(v));
        }
        "SMALLINT" => {
            tryv!(i16, |v: i16| Value::from(v as i64));
            tryv!(u16, |v: u16| Value::from(v as i64));
        }
        "MEDIUMINT" | "INT" | "INTEGER" => {
            tryv!(i32, |v: i32| Value::from(v as i64));
            tryv!(u32, |v: u32| Value::from(v as i64));
            tryv!(i64, |v: i64| Value::from(v));
        }
        "BIGINT" | "YEAR" => {
            tryv!(u64, |v: u64| Value::from(v));
            tryv!(i64, |v: i64| Value::from(v));
        }
        "BOOL" | "BOOLEAN" => {
            tryv!(i64, |v: i64| Value::from(v));
        }
        "DOUBLE" | "FLOAT" | "REAL" => {
            tryv!(f64, num_value);
            tryv!(i64, |v: i64| Value::from(v));
        }
        _ => {
            tryv!(String, |v: String| json_str(v));
            tryv!(i64, |v: i64| Value::from(v));
            tryv!(f64, num_value);
            if let Ok(bytes) = row.try_get::<Vec<u8>, _>(i) {
                return match String::from_utf8(bytes) {
                    Ok(s) => json_str(s),
                    Err(_) => Value::Null,
                };
            }
        }
    }
    Value::Null
}

fn num_value(f: f64) -> Value {
    // Los reales integrales se serializan como ENTERO (misma convención que el
    // proyecto hermano: `limit: 20`, no `20.0`).
    if f == f.trunc() && f.abs() < 9.0e15 {
        Value::from(f as i64)
    } else {
        Value::from(f)
    }
}

fn json_str(s: impl Into<String>) -> Value {
    Value::String(s.into())
}

pub fn quote_ident(name: &str) -> String {
    // Whitelist estricta de identificadores (anti-inyección en SQL dinámico).
    let clean: String = name
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '_')
        .collect();
    format!("`{clean}`")
}

// ---------------------------------------------------------------------------
// Timestamps
// ---------------------------------------------------------------------------

pub fn now_unix() -> i64 {
    chrono::Utc::now().timestamp()
}

/// Convierte un unix a ISO-8601 UTC (`2026-12-07T10:30:00.000000Z`) para la
/// serialización de los jobs.
pub fn unix_to_iso(unix: i64) -> String {
    chrono::DateTime::from_timestamp(unix, 0)
        .unwrap_or_else(chrono::Utc::now)
        .format("%Y-%m-%dT%H:%M:%S%.6fZ")
        .to_string()
}

// ---------------------------------------------------------------------------
// Esquema propio — idempotente (la llama serve(), migrate() y queue:work()).
// ---------------------------------------------------------------------------

pub async fn ensure_tables() -> ApiResult<()> {
    // Claves de API (autenticación estilo ocr-microservice). La clave en claro
    // NUNCA se almacena: solo su SHA-256 y el prefijo visible.
    execute(
        "CREATE TABLE IF NOT EXISTS api_keys (\
            id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,\
            name VARCHAR(255) NOT NULL,\
            key_hash CHAR(64) NOT NULL UNIQUE,\
            key_prefix VARCHAR(16) NOT NULL,\
            active TINYINT(1) NOT NULL DEFAULT 1,\
            rate_limit INT NOT NULL DEFAULT 60,\
            requests_count BIGINT NOT NULL DEFAULT 0,\
            last_used_at INT NULL,\
            created_at INT NOT NULL,\
            updated_at INT NULL,\
            INDEX api_keys_active_index (active)\
         )",
        &[],
    )
    .await?;

    // Cola duradera de órdenes de scraping. La fila conserva el resultado
    // (desviación consciente del driver database de Laravel, que borra los
    // completados: aquí la fila ES el objeto de dominio con su resultado).
    execute(
        "CREATE TABLE IF NOT EXISTS scrape_jobs (\
            id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,\
            job_id CHAR(36) NOT NULL UNIQUE,\
            api_key_id BIGINT NOT NULL,\
            job_type VARCHAR(16) NOT NULL,\
            status VARCHAR(16) NOT NULL DEFAULT 'queued',\
            url TEXT NOT NULL,\
            options LONGTEXT NOT NULL,\
            result LONGTEXT NULL,\
            documents_count INT NULL,\
            error TEXT NULL,\
            attempts INT NOT NULL DEFAULT 0,\
            max_tries INT NOT NULL DEFAULT 3,\
            reserved_at INT NULL,\
            available_at INT NOT NULL DEFAULT 0,\
            webhook_url TEXT NULL,\
            webhook_status VARCHAR(16) NULL,\
            queued_at INT NOT NULL,\
            started_at INT NULL,\
            finished_at INT NULL,\
            created_at INT NOT NULL,\
            updated_at INT NULL,\
            INDEX scrape_jobs_status_index (status),\
            INDEX scrape_jobs_available_index (status, available_at, id),\
            INDEX scrape_jobs_key_index (api_key_id)\
         )",
        &[],
    )
    .await?;
    Ok(())
}

/// Borra y recrea las tablas propias (solo para desarrollo/tests).
pub async fn fresh_tables() -> ApiResult<()> {
    execute("DROP TABLE IF EXISTS scrape_jobs", &[]).await?;
    execute("DROP TABLE IF EXISTS api_keys", &[]).await?;
    ensure_tables().await
}
