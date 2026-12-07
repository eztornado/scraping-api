//! Creación de órdenes de scraping (scrape / crawl / map).
//!
//! Patrón asíncrono del ocr-microservice: `POST` valida, encola y responde
//! enseguida con `job_id` + `check_url`; el worker procesa y el cliente hace
//! polling de `GET /api/jobs/{job_id}` (o espera el webhook opcional).

use larust_support::axum::response::{IntoResponse, Response};
use larust_support::serde_json::{json, Value};

use crate::config::app::config;
use crate::services::firecrawl;
use crate::support::auth::ApiKey;
use crate::support::db;
use crate::support::input::Input;
use crate::support::logging;
use crate::support::response::{validation_error, ApiResult};

pub struct ScrapeController;

impl ScrapeController {
    /// `POST /api/scrape` — scrape de UNA página.
    pub async fn create_scrape(key: ApiKey, input: Input) -> Response {
        match create_job(key, input, "scrape").await {
            Ok(response) => response,
            Err(e) => e.into_response(),
        }
    }

    /// `POST /api/crawl` — crawl multi-página de un sitio.
    pub async fn create_crawl(key: ApiKey, input: Input) -> Response {
        match create_job(key, input, "crawl").await {
            Ok(response) => response,
            Err(e) => e.into_response(),
        }
    }

    /// `POST /api/map` — descubrimiento de URLs (sin render).
    pub async fn create_map(key: ApiKey, input: Input) -> Response {
        match create_job(key, input, "map").await {
            Ok(response) => response,
            Err(e) => e.into_response(),
        }
    }
}

async fn create_job(key: ApiKey, input: Input, job_type: &str) -> ApiResult<Response> {
    let mut errors: Vec<(String, String)> = Vec::new();

    // --- url (obligatoria, http/https) ---
    let url = input.string("url").unwrap_or_default();
    if url.is_empty() {
        errors.push(("url".into(), "La url es obligatoria".into()));
    } else if let Err(msg) = validate_url(&url) {
        errors.push(("url".into(), msg));
    }

    // --- options (objeto opcional, whitelist por tipo en el worker) ---
    let options = input.object("options").unwrap_or_default();
    if let Some(Value::Array(formats)) = options.get("formats") {
        let formats: Vec<String> = formats
            .iter()
            .filter_map(|v| match v {
                Value::String(s) => Some(s.clone()),
                Value::Number(n) => Some(n.to_string()),
                _ => None,
            })
            .collect();
        let invalid = firecrawl::invalid_formats(&formats);
        if !invalid.is_empty() {
            errors.push((
                "options.formats".into(),
                format!(
                    "Formatos no soportados por el motor: {}",
                    invalid.join(", ")
                ),
            ));
        }
    }
    if job_type == "crawl" {
        if let Some(limit) = options.get("limit") {
            let ok = matches!(limit,
                Value::Number(n) if n.as_i64().is_some_and(|v| (1..=10_000).contains(&v)));
            if !ok {
                errors.push((
                    "options.limit".into(),
                    "limit debe ser un entero entre 1 y 10000".into(),
                ));
            }
        }
    }

    // --- webhook_url (opcional, http/https) ---
    let webhook_url = input.string("webhook_url").unwrap_or_default();
    if !webhook_url.is_empty() && validate_url(&webhook_url).is_err() {
        errors.push((
            "webhook_url".into(),
            "webhook_url debe ser una URL http(s) válida".into(),
        ));
    }

    // --- max_tries (opcional, 1..=10) ---
    let max_tries = input.i64("max_tries").unwrap_or(3).clamp(1, 10);

    if !errors.is_empty() {
        // 422 con los errores por campo dentro de data (mismo envoltorio).
        return Ok(validation_error(errors));
    }

    let now = db::now_unix();
    let job_id = uuid::Uuid::new_v4().to_string();
    let mut row = db::RowMap::new();
    row.insert("job_id".into(), json!(job_id));
    row.insert("api_key_id".into(), json!(key.id));
    row.insert("job_type".into(), json!(job_type));
    row.insert("status".into(), json!("queued"));
    row.insert("url".into(), json!(url));
    row.insert("options".into(), json!(Value::Object(options).to_string()));
    row.insert("attempts".into(), json!(0));
    row.insert("max_tries".into(), json!(max_tries));
    row.insert("available_at".into(), json!(now));
    row.insert("queued_at".into(), json!(now));
    row.insert("created_at".into(), json!(now));
    if !webhook_url.is_empty() {
        row.insert("webhook_url".into(), json!(webhook_url));
    }
    db::insert("scrape_jobs", &row).await?;

    logging::log_info(
        "Orden de scraping encolada",
        json!({ "job_id": job_id, "type": job_type, "key_id": key.id, "url": url }),
    );

    let cfg = config();
    let app_url = cfg["app_url"].as_str().unwrap_or("").trim_end_matches('/');
    Ok(crate::support::response::success_message(
        json!({
            "job_id": job_id,
            "type": job_type,
            "status": "queued",
            "url": url,
            "check_url": format!("{app_url}/api/jobs/{job_id}"),
        }),
        "Orden de scraping encolada",
    ))
}

/// Valida una URL http(s) con host PÚBLICO. Anti-SSRF: el mismo validador se
/// aplica a `url` y a `webhook_url` (el worker los alcanza desde la red
/// interna), así que localhost, nombres de servicios internos, hosts sin
/// punto y rangos IP privados/reservados se rechazan encolar.
pub fn validate_url(raw: &str) -> Result<(), String> {
    /// IP no alcanzable desde fuera: privada, loopback, link-local, CGNAT,
    /// benchmarking, documentación, multicast, reservada o mapeada a IPv4.
    fn is_blocked_ip(ip: std::net::IpAddr) -> bool {
        match ip {
            std::net::IpAddr::V4(v4) => {
                let o = v4.octets();
                v4.is_private()
                    || v4.is_loopback()
                    || v4.is_link_local()
                    || v4.is_broadcast()
                    || v4.is_documentation()
                    || v4.is_unspecified()
                    || v4.is_multicast()
                    || o[0] == 0
                    || (o[0] == 100 && (o[1] & 0xc0) == 64)
                    || (o[0] == 198 && (o[1] & 0xfe) == 18)
                    || o[0] >= 240
            }
            std::net::IpAddr::V6(v6) => {
                let s = v6.segments();
                v6.is_loopback()
                    || v6.is_unspecified()
                    || v6.is_multicast()
                    || (s[0] & 0xfe00) == 0xfc00 // ULA fc00::/7
                    || (s[0] & 0xffc0) == 0xfe80 // link-local fe80::/10
                    || (s[0] & 0xffc0) == 0xfec0 // site-local deprecated fec0::/10
                    || v6.to_ipv4().is_some_and(|v4| is_blocked_ip(std::net::IpAddr::V4(v4)))
            }
        }
    }

    let raw = raw.trim();
    let Some(rest) = raw
        .strip_prefix("https://")
        .or_else(|| raw.strip_prefix("http://"))
    else {
        return Err("La url debe usar el esquema http:// o https://".into());
    };
    let host_part = rest
        .split(['/', '?', '#'])
        .next()
        .unwrap_or_default()
        .split('@')
        .next_back()
        .unwrap_or_default();
    // IPv6 entre corchetes, con puerto o desnudo; si no, host[:puerto].
    let host = if let Some(rest) = host_part.strip_prefix('[') {
        rest.split(']').next().unwrap_or_default()
    } else if host_part.matches(':').count() > 1 {
        host_part // IPv6 desnudo (varios ':')
    } else {
        host_part.split(':').next().unwrap_or_default()
    };
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    if host.is_empty() {
        return Err("La url no tiene host".into());
    }
    if host.chars().any(char::is_whitespace) {
        return Err("La url contiene espacios".into());
    }
    // Hosts internos por nombre: localhost, servicios del compose, DNS de
    // Kubernetes, mDNS y sufijos .internal — un nombre de una sola etiqueta
    // (p. ej. `firecrawl`, `mariadb`) también queda fuera por no tener punto.
    if host == "localhost"
        || host.ends_with(".localhost")
        || host.ends_with(".local")
        || host.ends_with(".internal")
        || host.ends_with(".localdomain")
        || host.ends_with(".svc")
        || host.ends_with(".cluster.local")
        || host.ends_with(".home.arpa")
    {
        return Err("La url no puede apuntar a un host interno".into());
    }
    if let Ok(ip) = host.parse::<std::net::IpAddr>() {
        if is_blocked_ip(ip) {
            return Err("La url no puede apuntar a una IP interna".into());
        }
    } else if !host.contains('.')
        || host
            .split('.')
            .all(|part| part.chars().all(|c| c.is_ascii_digit()))
    {
        // Sin punto resuelve vía /etc/hosts o search-domain (SSRF ciego); con
        // solo dígitos son IPs en notación decimal/octal no estándar.
        return Err("La url no puede apuntar a un host interno".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::validate_url;

    #[test]
    fn acepta_urls_http_validas() {
        assert!(validate_url("https://example.com").is_ok());
        assert!(validate_url("http://example.com/a/b?x=1#f").is_ok());
        assert!(validate_url("  https://sub.example.com  ").is_ok());
        assert!(validate_url("https://example.com:8443/x").is_ok());
        assert!(validate_url("https://firecrawl.example.com").is_ok());
    }

    #[test]
    fn rechaza_lo_no_http_y_sin_host() {
        assert!(validate_url("ftp://example.com").is_err());
        assert!(validate_url("example.com").is_err());
        assert!(validate_url("https://").is_err());
        assert!(validate_url("https://ejemplo con espacios.com").is_err());
        assert!(validate_url("").is_err());
    }

    #[test]
    fn rechaza_hosts_internos_por_nombre() {
        assert!(validate_url("http://localhost").is_err());
        assert!(validate_url("http://localhost:8000/x").is_err());
        assert!(validate_url("http://foo.localhost").is_err());
        assert!(validate_url("http://nas.local").is_err());
        assert!(validate_url("https://api.internal").is_err());
        assert!(validate_url("http://svc.cluster.local").is_err());
        assert!(validate_url("http://equipo.home.arpa").is_err());
        // Servicios de la red docker interna (una etiqueta, sin punto).
        assert!(validate_url("http://firecrawl:3002").is_err());
        assert!(validate_url("http://mariadb/x").is_err());
        assert!(validate_url("http://rabbitmq:15672").is_err());
    }

    #[test]
    fn rechaza_ips_privadas_y_reservadas() {
        assert!(validate_url("http://127.0.0.1").is_err());
        assert!(validate_url("http://10.0.0.5").is_err());
        assert!(validate_url("http://192.168.1.10").is_err());
        assert!(validate_url("http://172.16.0.9").is_err());
        assert!(validate_url("http://169.254.169.254/latest/meta-data").is_err());
        assert!(validate_url("http://0.0.0.0").is_err());
        assert!(validate_url("http://100.64.0.1").is_err());
        assert!(validate_url("http://198.18.0.1").is_err());
        assert!(validate_url("http://240.1.1.1").is_err());
        assert!(validate_url("http://[::1]/x").is_err());
        assert!(validate_url("http://[fe80::1]").is_err());
        assert!(validate_url("http://[fd00::1]").is_err());
        // Notaciones decimales no estándar que algunos resolvers interpretan.
        assert!(validate_url("http://0177.0.0.1").is_err());
        assert!(validate_url("http://2130706433").is_err());
    }
}
