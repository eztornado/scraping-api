//! Cliente del motor **Firecrawl self-hosted** (API v1) y normalización de
//! resultados al formato estandarizado del scraping-api.
//!
//! El motor se autentica con `Authorization: Bearer FIRECRAWL_API_KEY`
//! (la `TEST_API_KEY` del compose, `USE_DB_AUTHENTICATION=false`). Cada tipo
//! de orden se traduce así:
//!
//! * `scrape` → `POST /v1/scrape` (una respuesta, un documento).
//! * `crawl`  → `POST /v1/crawl` (job interno del motor) + polling de
//!   `GET /v1/crawl/{id}` siguiendo la paginación (`next`) hasta completar.
//! * `map`    → `POST /v1/map` (descubrimiento de URLs, sin render).
//!
//! Normalización: TODOS los tipos producen `documents[]` con la misma forma
//! `{url, status_code, title, description, language, markdown, html,
//! raw_html, links, screenshot, actions, metadata}` — el consumidor nunca
//! conoce Firecrawl.

use larust_support::serde_json::{json, Map, Value};
use once_cell::sync::Lazy;
use std::time::Duration;

use crate::config::app::config;
use crate::support::response::{ApiError, ApiResult};

// ---------------------------------------------------------------------------
// Cliente
// ---------------------------------------------------------------------------

pub struct Client {
    http: reqwest::Client,
    base: String,
    key: String,
    poll_interval: Duration,
    poll_max: Duration,
}

static CLIENT: Lazy<Result<Client, String>> = Lazy::new(build);

/// Cliente compartido del proceso (API y worker). Se construye al primer uso
/// con la configuración del entorno.
pub fn client() -> ApiResult<&'static Client> {
    CLIENT.as_ref().map_err(|e| ApiError::internal(e.clone()))
}

fn build() -> Result<Client, String> {
    let cfg = config();
    let base = cfg["firecrawl_api_url"]
        .as_str()
        .unwrap_or("http://firecrawl:3002")
        .to_string();
    let key = cfg["firecrawl_api_key"].as_str().unwrap_or("").to_string();
    if key.is_empty() {
        return Err("FIRECRAWL_API_KEY no está configurado".to_string());
    }
    let timeout = Duration::from_secs(cfg["firecrawl_timeout_secs"].as_u64().unwrap_or(300).max(1));
    let http = reqwest::Client::builder()
        .timeout(timeout)
        .build()
        .map_err(|e| format!("cliente HTTP: {e}"))?;
    Ok(Client {
        http,
        base: base.trim_end_matches('/').to_string(),
        key,
        poll_interval: Duration::from_secs(
            cfg["firecrawl_crawl_poll_interval_secs"]
                .as_u64()
                .unwrap_or(3)
                .max(1),
        ),
        poll_max: Duration::from_secs(
            cfg["firecrawl_crawl_poll_max_secs"]
                .as_u64()
                .unwrap_or(1800)
                .max(1),
        ),
    })
}

impl Client {
    async fn post(&self, path: &str, body: &Value) -> ApiResult<Value> {
        let url = format!("{}{path}", self.base);
        let res = self
            .http
            .post(&url)
            .bearer_auth(&self.key)
            .json(body)
            .send()
            .await
            .map_err(|e| engine_error(format!("conexión con el motor fallida: {e}")))?;
        map_engine_response(res).await
    }

    async fn get(&self, url_or_path: &str) -> ApiResult<Value> {
        let url = if url_or_path.starts_with("http://") || url_or_path.starts_with("https://") {
            url_or_path.to_string()
        } else {
            format!("{}{url_or_path}", self.base)
        };
        let res = self
            .http
            .get(&url)
            .bearer_auth(&self.key)
            .send()
            .await
            .map_err(|e| engine_error(format!("conexión con el motor fallida: {e}")))?;
        map_engine_response(res).await
    }

    /// Sonda de salud: cualquier respuesta HTTP del motor (aunque sea la
    /// landing) demuestra conectividad y proceso vivo.
    pub async fn reachable(&self) -> bool {
        let url = format!("{}/", self.base);
        self.http
            .get(&url)
            .bearer_auth(&self.key)
            .send()
            .await
            .is_ok()
    }

    /// `POST /v1/scrape` — devuelve el documento crudo del motor
    /// (`{"success":true,"data":{...}}`) ya validado.
    pub async fn scrape(&self, url: &str, options: &Value) -> ApiResult<Value> {
        let mut body = options.as_object().cloned().unwrap_or_default();
        body.insert("url".into(), json!(url));
        let res = self.post("/v1/scrape", &Value::Object(body)).await?;
        doc_from_response(&res, "scrape")
    }

    /// `POST /v1/map` — devuelve la lista de enlaces descubiertos.
    pub async fn map(&self, url: &str, options: &Value) -> ApiResult<Vec<Value>> {
        let mut body = options.as_object().cloned().unwrap_or_default();
        body.insert("url".into(), json!(url));
        let res = self.post("/v1/map", &Value::Object(body)).await?;
        if res.get("success").and_then(Value::as_bool) != Some(true) {
            return Err(engine_error(engine_message(&res)));
        }
        // El motor envuelve los payloads de /v1/* en `data` (igual que scrape
        // y crawl): se lee `data.links` y, por compatibilidad, `links` en la
        // raíz. Sin lista de enlaces NO se devuelve vacío silencioso: es un
        // fallo del motor y el worker debe reintentarlo.
        let links = res
            .get("data")
            .and_then(|data| data.get("links"))
            .or_else(|| res.get("links"))
            .and_then(Value::as_array)
            .cloned()
            .ok_or_else(|| {
                engine_error(format!(
                    "respuesta map sin lista de enlaces: {}",
                    engine_message(&res)
                ))
            })?;
        Ok(links)
    }

    /// `POST /v1/crawl` + polling — devuelve (documentos crudos, info del
    /// crawl interno del motor). Sigue la paginación `next` hasta `completed`,
    /// con tope total `max_docs` (protege la fila `result`).
    pub async fn crawl(
        &self,
        url: &str,
        options: &Value,
        max_docs: usize,
    ) -> ApiResult<(Vec<Value>, Value)> {
        let mut body = options.as_object().cloned().unwrap_or_default();
        body.insert("url".into(), json!(url));
        let res = self.post("/v1/crawl", &Value::Object(body)).await?;
        let crawl_id = res
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                engine_error(format!(
                    "el motor no devolvió id de crawl: {}",
                    engine_message(&res)
                ))
            })?
            .to_string();
        let base_path = format!("/v1/crawl/{crawl_id}");

        let started = std::time::Instant::now();
        let mut docs: Vec<Value> = Vec::new();
        let mut total: i64 = 0;
        let mut completed: i64 = 0;
        let mut credits_used: i64 = 0;
        let mut next: Option<String> = Some(base_path.clone());

        while let Some(path) = next {
            if started.elapsed() > self.poll_max {
                return Err(engine_error(format!(
                    "polling del crawl {crawl_id} agotó el tiempo máximo ({}s) con {} documentos",
                    self.poll_max.as_secs(),
                    docs.len()
                )));
            }
            tokio::time::sleep(self.poll_interval).await;
            let status = self.get(&path).await?;
            match status.get("status").and_then(Value::as_str) {
                Some("failed") => {
                    return Err(engine_error(format!(
                        "el motor marcó el crawl {crawl_id} como failed: {}",
                        engine_message(&status)
                    )));
                }
                Some("completed") | Some("scraping") => {}
                other => {
                    return Err(engine_error(format!(
                        "estado de crawl desconocido: {:?}",
                        other.unwrap_or("sin estado")
                    )));
                }
            }
            total = status.get("total").and_then(Value::as_i64).unwrap_or(total);
            completed = status
                .get("completed")
                .and_then(Value::as_i64)
                .unwrap_or(completed);
            credits_used = status
                .get("creditsUsed")
                .and_then(Value::as_i64)
                .unwrap_or(credits_used);
            if let Some(batch) = status.get("data").and_then(Value::as_array) {
                for doc in batch {
                    if docs.len() >= max_docs {
                        break;
                    }
                    docs.push(doc.clone());
                }
            }
            // Paginación: `next` puede ser ruta relativa o URL absoluta.
            next = status
                .get("next")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(String::from)
                .filter(|_| docs.len() < max_docs);
        }

        let info = json!({
            "crawl_id": crawl_id,
            "total": total,
            "completed": completed,
            "pages": docs.len(),
            "credits_used": credits_used,
        });
        Ok((docs, info))
    }
}

/// Extrae el documento crudo de una respuesta `/v1/scrape`.
fn doc_from_response(res: &Value, what: &str) -> ApiResult<Value> {
    if res.get("success").and_then(Value::as_bool) != Some(true) {
        return Err(engine_error(format!(
            "el motor rechazó la orden {what}: {}",
            engine_message(res)
        )));
    }
    res.get("data")
        .cloned()
        .filter(|d| d.is_object())
        .ok_or_else(|| {
            engine_error(format!(
                "respuesta {what} sin data: {}",
                engine_message(res)
            ))
        })
}

fn engine_message(res: &Value) -> String {
    res.get("error")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .unwrap_or_else(|| res.to_string().chars().take(500).collect())
}

fn engine_error(message: impl Into<String>) -> ApiError {
    ApiError::unprocessable(message) // 422: fallo de la orden contra el motor
}

/// Traduce la respuesta HTTP del motor: `{"success":false,"error":"..."}` con
/// su status; el mensaje del motor viaja en el cuerpo (422) y la causa al log.
async fn map_engine_response(res: reqwest::Response) -> ApiResult<Value> {
    let status = res.status();
    let body: Value = res.json().await.unwrap_or(Value::Null);
    if status.is_success() {
        return Ok(body);
    }
    let message = format!(
        "el motor respondió HTTP {}: {}",
        status.as_u16(),
        engine_message(&body)
    );
    if status.as_u16() == 429 {
        Err(ApiError::too_many(
            "El motor está saturado (429); reintenta más tarde",
        ))
    } else {
        // 4xx y 5xx del motor: el mensaje del motor viaja completo (el worker
        // lo guarda en last_error y decide el reintento por attempts).
        Err(engine_error(message))
    }
}

// ---------------------------------------------------------------------------
// Validación y filtro de opciones (whitelist por tipo de orden)
// ---------------------------------------------------------------------------

/// Formatos válidos de `/v1/scrape` (scrapeOptions).
pub const VALID_FORMATS: &[&str] = &[
    "markdown",
    "html",
    "rawHtml",
    "links",
    "screenshot",
    "screenshot@fullPage",
];

const SCRAPE_OPTIONS: &[&str] = &[
    "formats",
    "onlyMainContent",
    "includeTags",
    "excludeTags",
    "headers",
    "waitFor",
    "timeout",
    "mobile",
    "skipTlsVerification",
    "removeBase64Images",
    "parsePDF",
    "proxy",
];

const CRAWL_OPTIONS: &[&str] = &[
    "limit",
    "maxDepth",
    "allowExternal",
    "allowSubdomains",
    "allowBackwardCrawling",
    "crawlEntireDomain",
    "ignoreSitemap",
    "includePaths",
    "excludePaths",
    "scrapeOptions",
];

const MAP_OPTIONS: &[&str] = &[
    "includeSubdomains",
    "search",
    "limit",
    "sitemapOnly",
    "ignoreSitemap",
];

/// Valida `formats` contra la lista del motor. Devuelve los inválidos.
pub fn invalid_formats(formats: &[String]) -> Vec<String> {
    formats
        .iter()
        .filter(|f| !VALID_FORMATS.contains(&f.as_str()))
        .cloned()
        .collect()
}

/// Aplica la whitelist por tipo: el consumidor puede mandar cualquier cosa en
/// `options` y solo las claves conocidas llegan al motor (superficie estable).
pub fn filter_options(job_type: &str, options: Option<&Map<String, Value>>) -> Value {
    let whitelist = match job_type {
        "crawl" => CRAWL_OPTIONS,
        "map" => MAP_OPTIONS,
        _ => SCRAPE_OPTIONS,
    };
    let mut out = Map::new();
    if let Some(options) = options {
        for (k, v) in options {
            if whitelist.contains(&k.as_str()) && !v.is_null() {
                out.insert(k.clone(), v.clone());
            }
        }
    }
    // `formats` por defecto: markdown + links (lo mínimo útil y barato).
    if matches!(job_type, "scrape" | "crawl") && !out.contains_key("formats") {
        out.insert("formats".into(), json!(["markdown", "links"]));
    }
    // scrapeOptions hereda la whitelist de scrape (va anidado en crawl).
    if let Some(Value::Object(inner)) = out.get("scrapeOptions") {
        let mut filtered = Map::new();
        for (k, v) in inner {
            if SCRAPE_OPTIONS.contains(&k.as_str()) && !v.is_null() {
                filtered.insert(k.clone(), v.clone());
            }
        }
        if !filtered.contains_key("formats") {
            filtered.insert("formats".into(), json!(["markdown", "links"]));
        }
        out.insert("scrapeOptions".into(), Value::Object(filtered));
    }
    Value::Object(out)
}

// ---------------------------------------------------------------------------
// Normalización — documento crudo del motor → documento estandarizado
// ---------------------------------------------------------------------------

/// Documento estandarizado: misma forma para scrape, crawl y map. Orden de
/// claves fijo (serde_json preserve_order) para respuestas comparables.
pub fn normalize_document(doc: &Value) -> Value {
    let metadata = doc.get("metadata").cloned().unwrap_or(Value::Null);
    let meta_str = |key: &str| {
        metadata
            .get(key)
            .and_then(Value::as_str)
            .map(String::from)
            .filter(|s| !s.is_empty())
    };
    let requested_url = doc.get("url").and_then(Value::as_str);
    let url = requested_url
        .or(meta_str("url").as_deref())
        .or(meta_str("sourceURL").as_deref())
        .unwrap_or_default()
        .to_string();

    let mut o = Map::new();
    o.insert("url".into(), json!(url));
    o.insert(
        "status_code".into(),
        metadata
            .get("statusCode")
            .and_then(Value::as_i64)
            .map(|v| json!(v))
            .unwrap_or(Value::Null),
    );
    o.insert(
        "title".into(),
        meta_str("title").map(|v| json!(v)).unwrap_or(Value::Null),
    );
    o.insert(
        "description".into(),
        meta_str("description")
            .map(|v| json!(v))
            .unwrap_or(Value::Null),
    );
    o.insert(
        "language".into(),
        meta_str("language")
            .map(|v| json!(v))
            .unwrap_or(Value::Null),
    );
    o.insert(
        "markdown".into(),
        doc.get("markdown").cloned().unwrap_or(Value::Null),
    );
    o.insert(
        "html".into(),
        doc.get("html").cloned().unwrap_or(Value::Null),
    );
    o.insert(
        "raw_html".into(),
        doc.get("rawHtml").cloned().unwrap_or(Value::Null),
    );
    o.insert(
        "links".into(),
        doc.get("links")
            .filter(|v| v.is_array())
            .cloned()
            .unwrap_or(Value::Null),
    );
    o.insert(
        "screenshot".into(),
        doc.get("screenshot").cloned().unwrap_or(Value::Null),
    );
    o.insert(
        "actions".into(),
        doc.get("actions").cloned().unwrap_or(Value::Null),
    );
    o.insert("metadata".into(), metadata);
    Value::Object(o)
}

/// Enlace de `/v1/map` → documento estandarizado mínimo (sin contenido:
/// map no renderiza). El enlace puede llegar como string o como objeto con
/// metadatos según la versión del motor.
pub fn normalize_link(link: &Value) -> Value {
    let mut o = Map::new();
    match link {
        Value::String(url) => {
            o.insert("url".into(), json!(url));
            o.insert("status_code".into(), Value::Null);
            o.insert("title".into(), Value::Null);
            o.insert("description".into(), Value::Null);
            o.insert("language".into(), Value::Null);
            o.insert("markdown".into(), Value::Null);
            o.insert("html".into(), Value::Null);
            o.insert("raw_html".into(), Value::Null);
            o.insert("links".into(), Value::Null);
            o.insert("screenshot".into(), Value::Null);
            o.insert("actions".into(), Value::Null);
            o.insert("metadata".into(), Value::Null);
        }
        Value::Object(obj) => {
            let url = obj.get("url").and_then(Value::as_str).unwrap_or_default();
            let metadata = obj.get("metadata").cloned().unwrap_or(Value::Null);
            let meta_str = |key: &str| {
                metadata
                    .get(key)
                    .and_then(Value::as_str)
                    .map(String::from)
                    .filter(|s| !s.is_empty())
            };
            o.insert("url".into(), json!(url));
            o.insert("status_code".into(), Value::Null);
            o.insert(
                "title".into(),
                obj.get("title")
                    .and_then(Value::as_str)
                    .or(meta_str("title").as_deref())
                    .map(|v| json!(v))
                    .unwrap_or(Value::Null),
            );
            o.insert(
                "description".into(),
                obj.get("description")
                    .and_then(Value::as_str)
                    .or(meta_str("description").as_deref())
                    .map(|v| json!(v))
                    .unwrap_or(Value::Null),
            );
            o.insert(
                "language".into(),
                meta_str("language")
                    .map(|v| json!(v))
                    .unwrap_or(Value::Null),
            );
            o.insert("markdown".into(), Value::Null);
            o.insert("html".into(), Value::Null);
            o.insert("raw_html".into(), Value::Null);
            o.insert("links".into(), Value::Null);
            o.insert("screenshot".into(), Value::Null);
            o.insert("actions".into(), Value::Null);
            o.insert("metadata".into(), metadata);
        }
        _ => return normalize_link(&json!("")),
    }
    Value::Object(o)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filtra_opciones_por_whitelist_y_anade_formats_por_defecto() {
        let mut options = Map::new();
        options.insert("limit".into(), json!(10));
        options.insert("hack".into(), json!("inyección"));
        // waitFor NO es opción de crawl a nivel raíz: va dentro de scrapeOptions.
        options.insert("waitFor".into(), json!(500));
        options.insert(
            "scrapeOptions".into(),
            json!({ "waitFor": 500, "hack2": "x" }),
        );
        let filtered = filter_options("crawl", Some(&options));
        assert_eq!(filtered["limit"], json!(10));
        assert!(
            filtered.get("waitFor").is_none(),
            "waitFor raíz no es opción de crawl"
        );
        assert!(
            filtered.get("hack").is_none(),
            "las claves desconocidas no llegan al motor"
        );
        assert_eq!(filtered["scrapeOptions"]["waitFor"], json!(500));
        assert!(
            filtered["scrapeOptions"].get("hack2").is_none(),
            "scrapeOptions también se filtra"
        );
        assert_eq!(
            filtered["scrapeOptions"]["formats"],
            json!(["markdown", "links"])
        );
    }

    #[test]
    fn scrape_sin_formats_recibe_markdown_y_links() {
        let filtered = filter_options("scrape", None);
        assert_eq!(filtered["formats"], json!(["markdown", "links"]));
    }

    #[test]
    fn map_no_recibe_formats() {
        let mut options = Map::new();
        options.insert("limit".into(), json!(50));
        let filtered = filter_options("map", Some(&options));
        assert!(filtered.get("formats").is_none());
        assert_eq!(filtered["limit"], json!(50));
    }

    #[test]
    fn formats_invalidos_se_detectan() {
        assert!(invalid_formats(&["markdown".into(), "html".into()]).is_empty());
        let bad = invalid_formats(&["markdown".into(), "pdf".into(), "xml".into()]);
        assert_eq!(bad, vec!["pdf".to_string(), "xml".to_string()]);
    }

    #[test]
    fn normaliza_documento_crudo_del_motor() {
        let raw = json!({
            "markdown": "# Hola",
            "html": "<h1>Hola</h1>",
            "links": ["https://otro.com"],
            "metadata": {
                "title": "Página",
                "description": "desc",
                "language": "es",
                "sourceURL": "https://origen.com",
                "url": "https://origen.com/final",
                "statusCode": 200,
                "ogMetadata": {"imagen": "x"}
            }
        });
        let doc = normalize_document(&raw);
        let keys: Vec<&str> = doc
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            vec![
                "url",
                "status_code",
                "title",
                "description",
                "language",
                "markdown",
                "html",
                "raw_html",
                "links",
                "screenshot",
                "actions",
                "metadata"
            ]
        );
        assert_eq!(doc["url"], json!("https://origen.com/final"));
        assert_eq!(doc["status_code"], json!(200));
        assert_eq!(doc["title"], json!("Página"));
        assert_eq!(doc["links"], json!(["https://otro.com"]));
        // metadata completo intacto (passthrough)
        assert_eq!(doc["metadata"]["ogMetadata"]["imagen"], json!("x"));
    }

    #[test]
    fn documento_sin_metadata_no_explota() {
        let doc = normalize_document(&json!({ "markdown": "solo texto" }));
        assert_eq!(doc["url"], json!(""));
        assert_eq!(doc["status_code"], Value::Null);
        assert_eq!(doc["markdown"], json!("solo texto"));
    }

    #[test]
    fn normaliza_enlace_string_y_objeto_de_map() {
        let as_string = normalize_link(&json!("https://x.com/a"));
        assert_eq!(as_string["url"], json!("https://x.com/a"));
        assert_eq!(as_string["markdown"], Value::Null);

        let as_object = normalize_link(
            &json!({"url": "https://x.com/b", "title": "B", "metadata": {"description": "desc b"}}),
        );
        assert_eq!(as_object["url"], json!("https://x.com/b"));
        assert_eq!(as_object["title"], json!("B"));
        assert_eq!(as_object["description"], json!("desc b"));
    }
}
