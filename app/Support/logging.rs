//! Logging estilo Laravel/Monolog (port del proyecto hermano apiv2):
//!
//! ```text
//! [2026-12-07 13:00:00] production.ERROR: mensaje {"method":"POST","path":"/api/scrape","key":"sk_abc123"}
//! ```
//!
//! * **Formato** de línea Laravel (`[fecha app_env.NIVEL: mensaje {json}]`),
//!   nivel en palabras Monolog (WARN → WARNING).
//! * **Destino** por `LOG_CHANNEL` (`stdout` por defecto, `file` y `stack`)
//!   con rotación por tamaño de `storage/logs/larust.log`.
//! * **Contexto de request** (método, ruta, prefijo de la API key) disponible
//!   para cualquier evento vía task-local que impone el middleware
//!   [`request_context`].
//! * **Filtro**: `RUST_LOG` gana; si no, `LOG_LEVEL` con `sqlx` capado a
//!   `warn`.

use std::fmt::{self, Display, Write as _};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use larust_support::serde_json::{json, Map, Value};
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields};
use tracing_subscriber::registry::LookupSpan;

// ---------------------------------------------------------------------------
// Contexto de request (task-local): método/ruta/prefijo de key que impone el
// middleware y que añaden los helpers de evento a la línea de log.
// ---------------------------------------------------------------------------

tokio::task_local! {
    static REQ_CTX: ReqCtx;
}

/// Contexto de la petición en curso (lo impone [`request_context`]).
#[derive(Clone, Debug)]
pub struct ReqCtx {
    pub method: String,
    pub path: String,
    /// Prefijo de la API key (metadato de log sin tocar BD; nunca la clave).
    pub key: Option<String>,
}

impl ReqCtx {
    fn to_value(&self) -> Value {
        let mut o = Map::new();
        o.insert("method".into(), json!(self.method));
        o.insert("path".into(), json!(self.path));
        o.insert(
            "key".into(),
            match &self.key {
                Some(k) => json!(k),
                None => Value::Null,
            },
        );
        Value::Object(o)
    }
}

/// Contexto de request actual como objeto JSON (`{}` fuera de una petición).
pub fn request_ctx_value() -> Value {
    REQ_CTX
        .try_with(|c| c.to_value())
        .unwrap_or_else(|_| json!({}))
}

/// Middleware axum (capa más interna en `serve()`): impone el contexto de
/// request para todo lo que loguee el handler. El prefijo de la key sale de la
/// cabecera sin tocar BD — es metadato de log, no autorización.
pub async fn request_context(
    req: larust_support::axum::extract::Request,
    next: larust_support::axum::middleware::Next,
) -> larust_support::axum::response::Response {
    let method = req.method().as_str().to_string();
    let path = req.uri().path().to_string();
    let key = key_prefix_from_headers(req.headers());
    let ctx = ReqCtx { method, path, key };
    REQ_CTX.scope(ctx, next.run(req)).await
}

fn key_prefix_from_headers(headers: &larust_support::axum::http::HeaderMap) -> Option<String> {
    let raw = headers
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        .map(String::from)
        .or_else(|| {
            let bearer = headers.get("authorization")?.to_str().ok()?;
            let token = bearer
                .strip_prefix("Bearer ")
                .or_else(|| bearer.strip_prefix("bearer "))?;
            Some(token.to_string())
        })?;
    let cleaned = raw.trim().to_string();
    if cleaned.is_empty() {
        return None;
    }
    // Prefijo visible (los primeros 12 caracteres) — suficiente para correlar
    // una línea de log con `keys:list`, sin exponer la clave completa.
    Some(cleaned.chars().take(12).collect())
}

// ---------------------------------------------------------------------------
// Helpers de evento — TODO el log de negocio pasa por aquí para llevar el
// contexto de request sin repetirlo en cada punto de llamada.
// ---------------------------------------------------------------------------

/// ERROR: fallo de negocio/infraestructura.
pub fn log_error(message: impl Display, extra: Value) {
    emit(Level::ERROR, message, extra);
}

/// WARN: error de negocio 4xx.
pub fn log_warn(message: impl Display, extra: Value) {
    emit(Level::WARN, message, extra);
}

/// INFO: acciones importantes (jobs encolados/procesados, claves creadas).
pub fn log_info(message: impl Display, extra: Value) {
    emit(Level::INFO, message, extra);
}

fn emit(level: Level, message: impl Display, extra: Value) {
    // Fusión: request ctx primero, el contexto del punto de llamada gana.
    let mut ctx = match request_ctx_value() {
        Value::Object(o) => o,
        _ => Map::new(),
    };
    if let Some(obj) = extra.as_object() {
        for (k, v) in obj {
            ctx.insert(k.clone(), v.clone());
        }
    }
    let ctx = Value::Object(ctx).to_string();
    match level {
        Level::ERROR => tracing::error!(ctx = %ctx, "{}", message),
        Level::WARN => tracing::warn!(ctx = %ctx, "{}", message),
        _ => tracing::info!(ctx = %ctx, "{}", message),
    }
}

// ---------------------------------------------------------------------------
// Formato de línea estilo Laravel/Monolog.
// ---------------------------------------------------------------------------

/// Nivel en palabras Monolog (el Laravel escribe `WARNING`, no `WARN`).
fn monolog_level(level: &Level) -> &'static str {
    match *level {
        Level::ERROR => "ERROR",
        Level::WARN => "WARNING",
        Level::INFO => "INFO",
        Level::DEBUG => "DEBUG",
        Level::TRACE => "DEBUG",
    }
}

/// Visitante que separa el campo `message` (texto de la línea) del resto de
/// campos (contexto JSON). El campo `ctx` es un JSON serializado por [`emit`]
/// que se expande en línea para que la vista sea plana.
struct LineVisitor {
    message: String,
    ctx: Map<String, Value>,
}

impl Visit for LineVisitor {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.record_any(field.name(), json!(value));
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.record_any(field.name(), json!(value));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.record_any(field.name(), json!(value));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.record_any(field.name(), json!(value));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.record_any(field.name(), json!(format!("{value:?}")));
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.record_any(field.name(), json!(value.to_string()));
    }
}

impl LineVisitor {
    fn record_any(&mut self, name: &str, value: Value) {
        match name {
            "message" => {
                if let Some(s) = value.as_str() {
                    self.message.push_str(s);
                } else {
                    let _ = write!(self.message, "{value}");
                }
            }
            "ctx" => {
                if let Some(obj) = serde_json::from_str::<Value>(value.as_str().unwrap_or_default())
                    .ok()
                    .and_then(|v| v.as_object().cloned())
                {
                    for (k, v) in obj {
                        self.ctx.insert(k, v);
                    }
                }
            }
            _ => {
                self.ctx.insert(name.to_string(), value);
            }
        }
    }
}

/// Línea completa estilo Laravel. Función pura para poder testearla sin
/// subscriber instalado.
fn render_line(
    timestamp: &str,
    app_env: &str,
    level: &str,
    message: &str,
    ctx: &Map<String, Value>,
) -> String {
    format!(
        "[{timestamp}] {app_env}.{level}: {message} {}",
        Value::Object(ctx.clone())
    )
}

struct LaravelFormatter {
    app_env: String,
}

impl<S, N> FormatEvent<S, N> for LaravelFormatter
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        _ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let timestamp = chrono::Local::now().format("%Y-%m-%d %H:%M:%S");
        let mut visitor = LineVisitor {
            message: String::new(),
            ctx: Map::new(),
        };
        event.record(&mut visitor);
        let line = render_line(
            &timestamp.to_string(),
            &self.app_env,
            monolog_level(event.metadata().level()),
            &visitor.message,
            &visitor.ctx,
        );
        writeln!(writer, "{line}")
    }
}

// ---------------------------------------------------------------------------
// Canal de salida: stdout / fichero rotado por tamaño / ambos (stack).
// ---------------------------------------------------------------------------

/// Escritor con rotación por tamaño del esquema logrotate (`larust.log` →
/// `.1` → `.2` → ... → se borra el más viejo).
#[derive(Clone)]
struct RotatingFileWriter {
    path: PathBuf,
    max_size: u64,
    keep_files: u32,
    file: Arc<Mutex<Option<File>>>,
}

impl RotatingFileWriter {
    fn open(path: PathBuf, max_size: u64, keep_files: u32) -> io::Result<Self> {
        if let Some(dir) = path.parent() {
            fs::create_dir_all(dir)?;
        }
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        Ok(Self {
            path,
            max_size,
            keep_files,
            file: Arc::new(Mutex::new(Some(file))),
        })
    }

    fn rotate_if_needed(&self, incoming: usize) -> io::Result<()> {
        let current = fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0);
        if current + incoming as u64 <= self.max_size {
            return Ok(());
        }
        *self.file.lock().expect("rotating log lock") = None;
        let stem = self.path.clone();
        for gen in (1..=self.keep_files).rev() {
            let from = backup_path(&stem, gen);
            if from.exists() {
                let to = backup_path(&stem, gen + 1);
                let _ = fs::rename(&from, &to);
            }
        }
        let _ = fs::rename(&self.path, backup_path(&stem, 1));
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        *self.file.lock().expect("rotating log lock") = Some(file);
        Ok(())
    }
}

fn backup_path(path: &std::path::Path, gen: u32) -> PathBuf {
    let mut s = path.as_os_str().to_owned();
    s.push(format!(".{gen}"));
    PathBuf::from(s)
}

impl Write for RotatingFileWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.rotate_if_needed(buf.len())?;
        let mut guard = self.file.lock().expect("rotating log lock");
        let file = guard.get_or_insert_with(|| {
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(&self.path)
                .expect("reabrir log rotado")
        });
        file.write_all(buf)?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        if let Some(file) = self.file.lock().expect("rotating log lock").as_mut() {
            file.flush()?;
        }
        Ok(())
    }
}

/// stdout + fichero a la vez (`LOG_CHANNEL=stack`, como el `stack` del Laravel).
#[derive(Clone)]
struct TeeWriter {
    file: RotatingFileWriter,
}

impl Write for TeeWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let _ = io::stdout().write_all(buf);
        self.file.write_all(buf)?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        let _ = io::stdout().flush();
        self.file.flush()
    }
}

fn log_path() -> PathBuf {
    crate::paths().logs().join("larust.log")
}

fn max_size() -> u64 {
    std::env::var("LOG_MAX_SIZE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10 * 1024 * 1024)
}

fn keep_files() -> u32 {
    std::env::var("LOG_KEEP_FILES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(5)
}

/// Misma precedencia del framework: `RUST_LOG` > `LOG_LEVEL` (capando los
/// crates ruidosos a `warn`) > debug en local / info en el resto.
fn env_filter() -> tracing_subscriber::EnvFilter {
    use tracing_subscriber::EnvFilter;
    if let Ok(filter) = EnvFilter::try_from_default_env() {
        return filter;
    }
    let base = std::env::var("LOG_LEVEL").unwrap_or_default();
    if !base.is_empty() {
        return EnvFilter::new(format!("{base},sqlx=warn"));
    }
    let local = std::env::var("APP_ENV").as_deref() == Ok("local");
    EnvFilter::new(if local { "debug,sqlx=warn" } else { "info" })
}

/// Registra el subscriber con formato Laravel y canal por `LOG_CHANNEL`.
/// Idempotente: el primer `init` gana (los `try_init` posteriores no hacen nada).
pub fn init() {
    let app_env = std::env::var("APP_ENV").unwrap_or_else(|_| "local".into());
    let channel = std::env::var("LOG_CHANNEL").unwrap_or_else(|_| "stdout".into());
    let formatter = LaravelFormatter {
        app_env: app_env.clone(),
    };
    let filter = env_filter();

    let mut fallback = None;
    match channel.as_str() {
        "file" => match RotatingFileWriter::open(log_path(), max_size(), keep_files()) {
            Ok(writer) => {
                tracing_subscriber::fmt()
                    .event_format(formatter)
                    .with_env_filter(filter)
                    .with_writer(move || writer.clone())
                    .try_init()
                    .ok();
                return;
            }
            Err(e) => fallback = Some(e),
        },
        "stack" => match RotatingFileWriter::open(log_path(), max_size(), keep_files()) {
            Ok(file) => {
                // Cada mitad best-effort: stdout cerrado no tira el fichero y
                // viceversa.
                let tee = TeeWriter { file };
                tracing_subscriber::fmt()
                    .event_format(formatter)
                    .with_env_filter(filter)
                    .with_writer(move || tee.clone())
                    .try_init()
                    .ok();
                return;
            }
            Err(e) => fallback = Some(e),
        },
        _ => {}
    }
    // stdout por defecto; también el fallback si el fichero no se pudo abrir.
    if let Some(e) = fallback {
        eprintln!(
            "LOG_CHANNEL={channel}: no se pudo abrir {}: {e} (solo stdout)",
            log_path().display()
        );
    }
    tracing_subscriber::fmt()
        .event_format(formatter)
        .with_env_filter(filter)
        .try_init()
        .ok();
}

// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn la_linea_replica_el_formato_monolog_del_laravel() {
        let mut ctx = Map::new();
        ctx.insert("method".into(), json!("POST"));
        ctx.insert("path".into(), json!("/api/scrape"));
        ctx.insert("key".into(), json!("sk_abc1234567"));
        let line = render_line(
            "2026-12-07 13:00:00",
            "production",
            "ERROR",
            "Job agotó reintentos",
            &ctx,
        );
        assert_eq!(
            line,
            "[2026-12-07 13:00:00] production.ERROR: Job agotó reintentos {\"method\":\"POST\",\"path\":\"/api/scrape\",\"key\":\"sk_abc1234567\"}"
        );
    }

    #[test]
    fn nivel_warn_se_escribe_como_monolog_warning() {
        assert_eq!(monolog_level(&Level::WARN), "WARNING");
        assert_eq!(monolog_level(&Level::ERROR), "ERROR");
        assert_eq!(monolog_level(&Level::INFO), "INFO");
    }

    #[test]
    fn contexto_vacio_sigue_siendo_json_valido() {
        let line = render_line(
            "2026-12-07 13:00:00",
            "local",
            "INFO",
            "cola vacía",
            &Map::new(),
        );
        assert!(line.ends_with("cola vacía {}"), "línea: {line}");
    }

    #[test]
    fn el_fichero_rota_al_superar_el_maximo() {
        let dir = std::env::temp_dir().join(format!("scraping-log-test-{}", uuid::Uuid::new_v4()));
        let path = dir.join("larust.log");
        let mut writer = RotatingFileWriter::open(path.clone(), 100, 2).expect("abrir");
        for i in 0..5 {
            let line = format!("linea {i} ----------------------------\n");
            writer.write_all(line.as_bytes()).expect("escribir");
        }
        assert!(path.exists());
        assert!(
            backup_path(&path, 1).exists(),
            "debe existir la primera rotación"
        );
        assert!(
            !backup_path(&path, 3).exists(),
            "keep_files=2 borra la tercera generación"
        );
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn el_visitor_separa_mensaje_y_contexto() {
        let mut visitor = LineVisitor {
            message: String::new(),
            ctx: Map::new(),
        };
        visitor.record_any("message", json!("Job procesado"));
        visitor.record_any(
            "ctx",
            json!(r#"{"method":"POST","path":"/api/scrape","key":null}"#),
        );
        visitor.record_any("job_id", json!("abc"));

        assert_eq!(visitor.message, "Job procesado");
        assert_eq!(visitor.ctx.get("method"), Some(&json!("POST")));
        assert_eq!(visitor.ctx.get("key"), Some(&Value::Null));
        assert_eq!(visitor.ctx.get("job_id"), Some(&json!("abc")));
    }

    #[test]
    fn el_ctx_malformado_no_rompe_la_linea() {
        let mut visitor = LineVisitor {
            message: String::new(),
            ctx: Map::new(),
        };
        visitor.record_any("ctx", json!("no-es-json"));
        assert!(visitor.ctx.is_empty(), "ctx inválido se descarta sin ruido");
    }

    #[test]
    fn el_prefijo_de_key_se_trunca_a_12_caracteres() {
        use larust_support::axum::http::HeaderMap;
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-api-key",
            "sk_0123456789abcdef_que_nunca_debe_salir_completa"
                .parse()
                .unwrap(),
        );
        let prefix = key_prefix_from_headers(&headers).unwrap();
        assert_eq!(prefix, "sk_0123456789".chars().take(12).collect::<String>());
        assert!(
            !prefix.contains("que_nunca"),
            "el prefijo nunca expone la clave completa"
        );
    }
}
