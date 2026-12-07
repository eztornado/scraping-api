//! Ejecución de UNA orden de scraping (fila `scrape_jobs` ya reclamada por el
//! worker): llama al motor Firecrawl, normaliza los documentos al formato
//! estandarizado y construye el JSON de resultado que se persiste en la fila.
//!
//! El bucle del worker (`Jobs/mod.rs`) decide reintentos/estado final; aquí
//! solo vive la traducción orden → motor → resultado estándar.

use crate::config::app::config;
use crate::services::firecrawl;
use crate::support::db::RowMap;
use larust_support::serde_json::{json, Map, Value};

/// Ejecuta el job. `Ok(Value)` es el resultado estandarizado ya listo para
/// persistir en `scrape_jobs.result`; `Err(String)` es el error de negocio
/// (el worker lo guarda en `last_error` y decide reintento).
pub async fn execute(row: &RowMap) -> Result<Value, String> {
    let job_id = str_field(row, "job_id");
    let job_type = str_field(row, "job_type");
    let url = str_field(row, "url");
    let options: Map<String, Value> = row
        .get("options")
        .and_then(Value::as_str)
        .and_then(|s| serde_json::from_str::<Value>(s).ok())
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();

    tracing::info!(job_id = %job_id, job_type = %job_type, url = %url, "Ejecutando orden de scraping");
    let started = std::time::Instant::now();

    let client = firecrawl::client().map_err(|e| e.message.clone())?;
    // Whitelist por tipo (contrato del README): solo las claves conocidas
    // llegan al motor y el `formats` por defecto se aplica si el cliente no
    // envió ninguno — sin esto, claves arbitrarias viajan al motor y un
    // scrape sin `formats` vuelve sin contenido.
    let filtered = firecrawl::filter_options(&job_type, Some(&options));
    let (raw_documents, crawl_info) = match job_type.as_str() {
        "scrape" => {
            let doc = client
                .scrape(&url, &filtered)
                .await
                .map_err(|e| e.message.clone())?;
            (vec![doc], Value::Null)
        }
        "crawl" => {
            let max_docs = config()["worker_max_docs"].as_u64().unwrap_or(500) as usize;
            let (docs, info) = client
                .crawl(&url, &filtered, max_docs)
                .await
                .map_err(|e| e.message.clone())?;
            (docs, info)
        }
        "map" => {
            let links = client
                .map(&url, &filtered)
                .await
                .map_err(|e| e.message.clone())?;
            (links, Value::Null)
        }
        other => return Err(format!("Tipo de orden desconocido: {other}")),
    };

    let documents: Vec<Value> = match job_type.as_str() {
        "map" => raw_documents
            .iter()
            .map(firecrawl::normalize_link)
            .collect(),
        _ => raw_documents
            .iter()
            .map(firecrawl::normalize_document)
            .collect(),
    };

    tracing::info!(
        job_id = %job_id,
        job_type = %job_type,
        documents = documents.len(),
        duration_ms = started.elapsed().as_millis() as u64,
        "Orden completada"
    );

    Ok(json!({
        "job_id": job_id,
        "type": job_type,
        "url": url,
        "status": "completed",
        "documents": documents,
        "crawl_info": crawl_info,
        "error": Value::Null,
    }))
}

fn str_field(row: &RowMap, key: &str) -> String {
    row.get(key)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}
