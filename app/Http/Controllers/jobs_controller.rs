//! Consulta y gestión de órdenes de scraping: listado paginado, detalle con
//! resultado estandarizado, cancelación y datos de la clave llamante.
//!
//! Aislamiento por clave: SOLO se ven los jobs de la API key que llama
//! (WHERE api_key_id = ?), como el scope por usuario del proyecto hermano.

use larust_support::axum::extract::{Path, RawQuery};
use larust_support::axum::response::Response;
use larust_support::serde_json::{json, Map, Value};

use crate::support::auth::ApiKey;
use crate::support::db::{self, RowMap};
use crate::support::response::{ApiError, ApiResult};
use crate::support::{logging, response};

pub struct JobsController;

impl JobsController {
    /// `GET /api/jobs?page=1&per_page=20&status=&type=`
    pub async fn index(key: ApiKey, RawQuery(query): RawQuery) -> ApiResult<Response> {
        let params = parse_query(query.as_deref());
        let page = params
            .get("page")
            .and_then(|v| v.parse::<i64>().ok())
            .filter(|v| *v >= 1)
            .unwrap_or(1);
        let per_page = params
            .get("per_page")
            .and_then(|v| v.parse::<i64>().ok())
            .filter(|v| *v >= 1)
            .map(|v| v.min(100))
            .unwrap_or(20);

        let mut where_clauses: Vec<String> = vec!["api_key_id = ?".into()];
        let mut binds: Vec<Value> = vec![json!(key.id)];
        if let Some(status) = sanitize_filter(
            &params,
            "status",
            &["queued", "processing", "completed", "failed", "cancelled"],
        ) {
            where_clauses.push("status = ?".into());
            binds.push(json!(status));
        }
        if let Some(job_type) = sanitize_filter(&params, "type", &["scrape", "crawl", "map"]) {
            where_clauses.push("job_type = ?".into());
            binds.push(json!(job_type));
        }
        let where_sql = where_clauses.join(" AND ");

        let total = db::count("scrape_jobs", Some(&where_sql), &binds).await?;
        let offset = (page - 1) * per_page;
        let sql = format!(
            "SELECT * FROM {} WHERE {} ORDER BY id DESC LIMIT {} OFFSET {}",
            db::quote_ident("scrape_jobs"),
            where_sql,
            per_page,
            offset
        );
        let rows = db::select(&sql, &binds).await?;
        let items: Vec<Value> = rows.iter().map(job_summary).collect();
        let last_page = ((total + per_page - 1) / per_page).max(1);

        Ok(response::success(json!({
            "items": items,
            "page": page,
            "per_page": per_page,
            "total": total,
            "last_page": last_page,
        })))
    }

    /// `GET /api/jobs/{job_id}` — estado + resultado estandarizado.
    pub async fn show(key: ApiKey, Path(job_id): Path<String>) -> ApiResult<Response> {
        let Some(row) = job_of_key(&key, &job_id).await? else {
            return Err(ApiError::not_found("Job no encontrado"));
        };
        Ok(response::success(job_full(&row)))
    }

    /// `DELETE /api/jobs/{job_id}` — cancela un job pendiente (queued).
    pub async fn cancel(key: ApiKey, Path(job_id): Path<String>) -> ApiResult<Response> {
        let Some(row) = job_of_key(&key, &job_id).await? else {
            return Err(ApiError::not_found("Job no encontrado"));
        };
        let status = row.get("status").and_then(Value::as_str).unwrap_or("");
        if status != "queued" {
            return Err(ApiError::conflict(format!(
                "Solo se pueden cancelar jobs encolados (estado actual: {status})"
            )));
        }
        let now = db::now_unix();
        let updated = db::execute(
            "UPDATE scrape_jobs SET status = 'cancelled', finished_at = ?, updated_at = ? \
             WHERE id = ? AND status = 'queued'",
            &[
                json!(now),
                json!(now),
                json!(row.get("id").and_then(Value::as_i64).unwrap_or(0)),
            ],
        )
        .await?;
        if updated == 0 {
            // Un worker reclamó el job en la ventana entre la lectura y el
            // UPDATE: ya no es cancelable.
            return Err(ApiError::conflict(
                "El job dejó de estar encolado mientras se cancelaba (un worker lo reclamó)",
            ));
        }
        logging::log_info(
            "Job cancelado",
            json!({ "job_id": job_id, "key_id": key.id }),
        );
        Ok(response::success_message(
            json!({ "job_id": job_id, "status": "cancelled" }),
            "Job cancelado",
        ))
    }
}

/// `GET /api/me` — datos y uso de la API key llamante.
pub async fn me(key: ApiKey) -> ApiResult<Response> {
    let row = db::select_one(
        "SELECT requests_count, last_used_at, created_at, updated_at FROM api_keys WHERE id = ? LIMIT 1",
        &[json!(key.id)],
    )
    .await?
    .unwrap_or_default();
    let mut data = key.to_public(Some(&row));
    let total = db::count("scrape_jobs", Some("api_key_id = ?"), &[json!(key.id)]).await?;
    let pending = db::count(
        "scrape_jobs",
        Some("api_key_id = ? AND status IN ('queued','processing')"),
        &[json!(key.id)],
    )
    .await?;
    if let Some(obj) = data.as_object_mut() {
        obj.insert("jobs_total".into(), json!(total));
        obj.insert("jobs_pending".into(), json!(pending));
    }
    Ok(response::success(data))
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

async fn job_of_key(key: &ApiKey, job_id: &str) -> ApiResult<Option<RowMap>> {
    db::select_one(
        "SELECT * FROM scrape_jobs WHERE job_id = ? AND api_key_id = ? LIMIT 1",
        &[json!(job_id), json!(key.id)],
    )
    .await
}

/// Resumen de job para listados (sin `result`: puede ser enorme).
fn job_summary(row: &RowMap) -> Value {
    let mut o = Map::new();
    o.insert("job_id".into(), jstr(row, "job_id"));
    o.insert("type".into(), jstr(row, "job_type"));
    o.insert("status".into(), jstr(row, "status"));
    o.insert("url".into(), jstr(row, "url"));
    o.insert("attempts".into(), jnum(row, "attempts"));
    o.insert("max_tries".into(), jnum(row, "max_tries"));
    o.insert("queued_at".into(), jiso(row, "queued_at"));
    o.insert("started_at".into(), jiso(row, "started_at"));
    o.insert("finished_at".into(), jiso(row, "finished_at"));
    o.insert(
        "error".into(),
        row.get("error")
            .cloned()
            .filter(|v| !v.is_null())
            .unwrap_or(Value::Null),
    );
    // duration_ms calculado (started_at → finished_at; fallback queued_at).
    let finished = row.get("finished_at").and_then(Value::as_i64);
    let started = row.get("started_at").and_then(Value::as_i64);
    let queued = row.get("queued_at").and_then(Value::as_i64).unwrap_or(0);
    o.insert(
        "duration_ms".into(),
        match finished {
            Some(f) => json!((f - started.unwrap_or(queued)).max(0) * 1000),
            None => Value::Null,
        },
    );
    o.insert(
        "documents_count".into(),
        row.get("documents_count").cloned().unwrap_or(Value::Null),
    );
    Value::Object(o)
}

/// Detalle completo de job con el resultado estandarizado parseado.
fn job_full(row: &RowMap) -> Value {
    let mut o = job_summary(row).as_object().cloned().unwrap_or_default();
    o.insert(
        "webhook_url".into(),
        row.get("webhook_url").cloned().unwrap_or(Value::Null),
    );
    o.insert(
        "webhook_status".into(),
        row.get("webhook_status").cloned().unwrap_or(Value::Null),
    );
    o.insert(
        "options".into(),
        row.get("options")
            .and_then(Value::as_str)
            .and_then(|s| serde_json::from_str::<Value>(s).ok())
            .unwrap_or(Value::Null),
    );
    o.insert(
        "result".into(),
        row.get("result")
            .and_then(Value::as_str)
            .and_then(|s| serde_json::from_str::<Value>(s).ok())
            .unwrap_or(Value::Null),
    );
    Value::Object(o)
}

fn jstr(row: &RowMap, key: &str) -> Value {
    json!(row.get(key).and_then(Value::as_str).unwrap_or_default())
}

fn jnum(row: &RowMap, key: &str) -> Value {
    json!(row.get(key).and_then(Value::as_i64).unwrap_or(0))
}

/// unix → ISO-8601 UTC (null si la columna es NULL o 0).
fn jiso(row: &RowMap, key: &str) -> Value {
    match row.get(key).and_then(Value::as_i64) {
        Some(ts) if ts > 0 => json!(db::unix_to_iso(ts)),
        _ => Value::Null,
    }
}

/// Filtra un parámetro de query contra una whitelist (anti-inyección de ORDER
/// ni estados inventados: lo desconocido se ignora, no falla).
fn sanitize_filter(params: &HashMap, name: &str, allowed: &[&str]) -> Option<String> {
    let value = params.get(name)?;
    if allowed.contains(&value.as_str()) {
        Some(value.clone())
    } else {
        None
    }
}

type HashMap = std::collections::HashMap<String, String>;

fn parse_query(query: Option<&str>) -> HashMap {
    let mut map = HashMap::new();
    let Some(query) = query else { return map };
    for (k, v) in larust_support::validation::form_urlencoded::parse(query.as_bytes()) {
        map.insert(k.into_owned(), v.into_owned());
    }
    map
}

#[cfg(test)]
mod tests {
    use super::{job_summary, parse_query, sanitize_filter};
    use crate::support::db::RowMap;
    use larust_support::serde_json::json;

    #[test]
    fn el_resumen_no_incluye_el_resultado() {
        let mut row = RowMap::new();
        row.insert("job_id".into(), json!("abc"));
        row.insert("job_type".into(), json!("scrape"));
        row.insert("status".into(), json!("completed"));
        row.insert("url".into(), json!("https://x.com"));
        row.insert("result".into(), json!("(json enorme)"));
        let summary = job_summary(&row);
        assert!(
            summary.get("result").is_none(),
            "el listado nunca arrastra result"
        );
        assert_eq!(summary["job_id"], json!("abc"));
    }

    #[test]
    fn filtros_fuera_de_whitelist_se_ignoran() {
        let mut params = parse_query(Some("status=completed&type=crawl"));
        assert_eq!(
            sanitize_filter(&params, "status", &["queued", "completed"]),
            Some("completed".into())
        );
        params.insert("status".into(), "DROP".into());
        assert_eq!(
            sanitize_filter(&params, "status", &["queued", "completed"]),
            None
        );
        assert_eq!(
            sanitize_filter(&params, "type", &["scrape", "crawl"]),
            Some("crawl".into())
        );
    }
}
