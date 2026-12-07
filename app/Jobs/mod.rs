//! Worker de la cola sobre MySQL (tabla `scrape_jobs`), semántica del driver
//! `database` de Laravel con claim optimista por id:
//!
//! - claim: `UPDATE ... WHERE id = ? AND status = 'queued'` — dos workers
//!   competidores no pueden llevarse la misma fila (0 filas → siguiente
//!   candidato).
//! - reintento con backoff (`WORKER_RETRY_AFTER_SECS`) hasta `max_tries`
//!   (columna por job); agotados → `failed` conservando `last_error`.
//! - los jobs 'processing' sin terminar tras `WORKER_STALE_PROCESSING_SECS`
//!   (medidos sobre `reserved_at`) se consideran huérfanos (worker caído):
//!   se reencolan solo si les quedan intentos; agotados → `failed`.
//! - propiedad del claim: todo UPDATE de resultado exige
//!   `status = 'processing' AND reserved_at = <claim>`; un worker que perdió
//!   el claim (su job fue reencolado y reclamado por otro) descarta su
//!   resultado y no dispara webhook.
//! - los completados SE CONSERVAN con `finished_at` (la fila es el objeto de
//!   dominio con su resultado, no solo evidencia de cola).
//! - webhook opcional: si la orden trae `webhook_url`, al terminar (completed
//!   o failed definitivo) se hace POST del resumen.

pub mod run_scrape;

use crate::config::app::config;
use crate::support::db::{self, RowMap};
use crate::support::response::ApiResult;
use larust_support::serde_json::{json, Value};

/// Poll del worker (segundos entre ciclos con la cola vacía).
pub fn poll_secs() -> u64 {
    config()["worker_poll_secs"].as_u64().unwrap_or(3).max(1)
}

/// Ejecuta UN ciclo del worker. Ok(true) si procesó un job.
///
/// Propiedad del claim: `reserved_at` se fija en el claim y no se reescribe
/// durante la ejecución; TODOS los UPDATEs de resultado van condicionados a
/// `status = 'processing' AND reserved_at = ?`. Si el sweeper reencoló el job
/// (worker lento/cortado) y otro worker lo reclamó, el claim antiguo afecta 0
/// filas: su resultado se descarta y NO dispara webhook (evita doble
/// ejecución efectiva y webhooks duplicados).
pub async fn run_once() -> ApiResult<bool> {
    requeue_stale().await?;
    let Some(row) = claim_job().await? else {
        return Ok(false);
    };
    let id = row.get("id").and_then(Value::as_i64).unwrap_or(0);
    let claim = row.get("reserved_at").and_then(Value::as_i64).unwrap_or(0);
    let job_id = row
        .get("job_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let job_type = row
        .get("job_type")
        .and_then(Value::as_str)
        .unwrap_or("unknown")
        .to_string();
    let attempts = row.get("attempts").and_then(Value::as_i64).unwrap_or(1);
    let max_tries = row.get("max_tries").and_then(Value::as_i64).unwrap_or(3);

    tracing::info!(job_id = %job_id, job_type = %job_type, attempts, "Procesando job");
    let result = run_scrape::execute(&row).await;
    let now = db::now_unix();

    match result {
        Ok(result_value) => {
            let documents_count = result_value
                .get("documents")
                .and_then(Value::as_array)
                .map(|a| a.len() as i64)
                .unwrap_or(0);
            let updated = db::execute(
                "UPDATE scrape_jobs SET status = 'completed', result = ?, documents_count = ?, \
                 error = NULL, finished_at = ?, reserved_at = NULL, updated_at = ? \
                 WHERE id = ? AND status = 'processing' AND reserved_at = ?",
                &[
                    json!(result_value.to_string()),
                    json!(documents_count),
                    json!(now),
                    json!(now),
                    json!(id),
                    json!(claim),
                ],
            )
            .await?;
            if updated == 0 {
                tracing::warn!(
                    job_id = %job_id, job_type = %job_type,
                    "Claim perdido tras ejecutar: el job fue reencolado; resultado descartado"
                );
                return Ok(true);
            }
            tracing::info!(job_id = %job_id, job_type = %job_type, "Job completado");
            notify_webhook(&row, "job.completed", None).await;
        }
        Err(err) => {
            if attempts >= max_tries {
                let updated = db::execute(
                    "UPDATE scrape_jobs SET status = 'failed', error = ?, \
                     finished_at = ?, reserved_at = NULL, updated_at = ? \
                     WHERE id = ? AND status = 'processing' AND reserved_at = ?",
                    &[json!(err), json!(now), json!(now), json!(id), json!(claim)],
                )
                .await?;
                if updated == 0 {
                    tracing::warn!(
                        job_id = %job_id, job_type = %job_type,
                        "Claim perdido tras fallar: el job fue reencolado; error descartado"
                    );
                    return Ok(true);
                }
                tracing::error!(
                    job_id = %job_id, job_type = %job_type, attempts, max_tries,
                    error = %err, "Job agotó reintentos → failed"
                );
                notify_webhook(&row, "job.failed", Some(&err)).await;
            } else {
                let retry_after = config()["worker_retry_after_secs"]
                    .as_i64()
                    .unwrap_or(90)
                    .max(1);
                let updated = db::execute(
                    "UPDATE scrape_jobs SET status = 'queued', reserved_at = NULL, \
                     available_at = ?, error = ?, updated_at = ? \
                     WHERE id = ? AND status = 'processing' AND reserved_at = ?",
                    &[
                        json!(now + retry_after),
                        json!(err),
                        json!(now),
                        json!(id),
                        json!(claim),
                    ],
                )
                .await?;
                if updated == 0 {
                    tracing::warn!(
                        job_id = %job_id, job_type = %job_type,
                        "Claim perdido tras fallar: el job fue reencolado; release omitido"
                    );
                    return Ok(true);
                }
                tracing::warn!(
                    job_id = %job_id, job_type = %job_type, attempts, max_tries,
                    retry_after, error = %err, "Job falló → release con backoff"
                );
            }
        }
    }
    Ok(true)
}

/// Bucle del worker (`queue:work`). Duerme `WORKER_POLL_SECS` entre ciclos
/// vacíos, indefinidamente hasta que el proceso reciba señal.
pub async fn run_loop() -> ApiResult<()> {
    tracing::info!(
        poll_secs = poll_secs(),
        retry_after = config()["worker_retry_after_secs"].as_i64().unwrap_or(90),
        stale_processing = config()["worker_stale_processing_secs"]
            .as_i64()
            .unwrap_or(900),
        "queue:work iniciado"
    );
    loop {
        let processed = run_once().await?;
        if !processed {
            tokio::time::sleep(std::time::Duration::from_secs(poll_secs())).await;
        }
    }
}

/// Reclama el siguiente job disponible (claim optimista por id): SELECT del
/// candidato + UPDATE condicionado. Si otro worker lo ganó, prueba el
/// siguiente candidato (hasta 5 intentos por ciclo).
async fn claim_job() -> ApiResult<Option<RowMap>> {
    let now = db::now_unix();
    for _ in 0..5 {
        let Some(candidate) = db::select_one(
            "SELECT id FROM scrape_jobs WHERE status = 'queued' AND available_at <= ? \
             ORDER BY id LIMIT 1",
            &[json!(now)],
        )
        .await?
        else {
            return Ok(None);
        };
        let id = candidate.get("id").and_then(Value::as_i64).unwrap_or(0);
        let claimed = db::execute(
            "UPDATE scrape_jobs SET status = 'processing', reserved_at = ?, started_at = ?, \
             attempts = attempts + 1, updated_at = ? \
             WHERE id = ? AND status = 'queued'",
            &[json!(now), json!(now), json!(now), json!(id)],
        )
        .await?;
        if claimed == 0 {
            continue; // otro worker lo reclamó primero
        }
        let row = db::select_one("SELECT * FROM scrape_jobs WHERE id = ?", &[json!(id)]).await?;
        return Ok(row);
    }
    Ok(None)
}

/// Reencola jobs 'processing' huérfanos: un worker cayó a mitad de ejecución y
/// nadie liberará la fila. La frescura se mide sobre `reserved_at` (fijado en
/// el claim y NO reescrito durante la ejecución — `started_at` sí se reescribe
/// en cada claim y marcaría como huérfano un job largo pero vivo). Con
/// intentos disponibles vuelve a 'queued' (tope `attempts < max_tries`: un
/// job agotado NUNCA se reencola); agotados pasan a 'failed' definitivo con
/// webhook. Ambos UPDATEs van condicionados al claim para no tocar una fila
/// que otro worker haya reclamado mientras decidíamos.
async fn requeue_stale() -> ApiResult<()> {
    let now = db::now_unix();
    let stale_secs = config()["worker_stale_processing_secs"]
        .as_i64()
        .unwrap_or(900)
        .max(1);
    let stale_before = now - stale_secs;

    // 1) Huérfanos con reintentos agotados → failed definitivo.
    let exhausted = db::select(
        "SELECT * FROM scrape_jobs \
         WHERE status = 'processing' AND reserved_at IS NOT NULL AND reserved_at < ? \
         AND attempts >= max_tries",
        &[json!(stale_before)],
    )
    .await?;
    for row in &exhausted {
        let id = row.get("id").and_then(Value::as_i64).unwrap_or(0);
        let claim = row.get("reserved_at").and_then(Value::as_i64).unwrap_or(0);
        let job_id = row
            .get("job_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let err = "El worker murió durante la ejecución y el job agotó sus reintentos".to_string();
        let updated = db::execute(
            "UPDATE scrape_jobs SET status = 'failed', error = ?, finished_at = ?, \
             reserved_at = NULL, updated_at = ? \
             WHERE id = ? AND status = 'processing' AND reserved_at = ?",
            &[
                json!(err.clone()),
                json!(now),
                json!(now),
                json!(id),
                json!(claim),
            ],
        )
        .await?;
        if updated > 0 {
            tracing::error!(
                job_id = %job_id, stale_secs,
                "Job 'processing' huérfano agotó reintentos → failed"
            );
            notify_webhook(row, "job.failed", Some(&err)).await;
        }
    }

    // 2) Huérfanos con intentos disponibles → reencolar (los attempts se
    //    conservan: se agotarán si el fallo es persistente).
    let requeued = db::execute(
        "UPDATE scrape_jobs SET status = 'queued', reserved_at = NULL, \
         available_at = ?, updated_at = ? \
         WHERE status = 'processing' AND reserved_at IS NOT NULL AND reserved_at < ? \
         AND attempts < max_tries",
        &[json!(now), json!(now), json!(stale_before)],
    )
    .await?;
    if requeued > 0 {
        tracing::warn!(
            count = requeued,
            stale_secs,
            "Reencolados jobs 'processing' huérfanos"
        );
    }
    Ok(())
}

/// POST del resumen al webhook de la orden (best-effort: nunca tumba el job —
/// solo registra `webhook_status`). El resultado completo NO viaja (puede ser
/// enorme); el receptor consulta `check_url` con su API key.
async fn notify_webhook(row: &RowMap, event: &str, error: Option<&str>) {
    let Some(webhook_url) = row
        .get("webhook_url")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    else {
        return;
    };
    let job_id = row
        .get("job_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let job_type = row
        .get("job_type")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let url = row
        .get("url")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let status = if event == "job.completed" {
        "completed"
    } else {
        "failed"
    };
    let cfg = config();
    let app_url = cfg["app_url"].as_str().unwrap_or("").trim_end_matches('/');
    let started_at = row.get("started_at").and_then(Value::as_i64);
    let queued_at = row.get("queued_at").and_then(Value::as_i64).unwrap_or(0);
    let now = db::now_unix();
    let duration_ms = match started_at {
        Some(s) => (now - s).max(0) * 1000,
        None => (now - queued_at).max(0) * 1000,
    };

    let body = json!({
        "event": event,
        "job_id": job_id,
        "type": job_type,
        "url": url,
        "status": status,
        "duration_ms": duration_ms,
        "check_url": format!("{app_url}/api/jobs/{job_id}"),
        "error": match error {
            Some(e) => json!(e),
            None => Value::Null,
        },
    });

    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(15))
        .build();
    let outcome = async {
        let client = client.ok()?;
        client.post(webhook_url).json(&body).send().await.ok()
    };
    match outcome.await {
        Some(res) if res.status().is_success() => {
            let _ = db::execute(
                "UPDATE scrape_jobs SET webhook_status = 'sent', updated_at = ? \
                 WHERE job_id = ?",
                &[json!(now), json!(job_id)],
            )
            .await;
            tracing::info!(job_id = %job_id, event, "Webhook entregado");
        }
        Some(res) => {
            let _ = db::execute(
                "UPDATE scrape_jobs SET webhook_status = 'failed', updated_at = ? \
                 WHERE job_id = ?",
                &[json!(now), json!(job_id)],
            )
            .await;
            tracing::warn!(job_id = %job_id, event, http_status = res.status().as_u16(), "Webhook no aceptado");
        }
        None => {
            let _ = db::execute(
                "UPDATE scrape_jobs SET webhook_status = 'failed', updated_at = ? \
                 WHERE job_id = ?",
                &[json!(now), json!(job_id)],
            )
            .await;
            tracing::warn!(job_id = %job_id, event, "Webhook no entregable");
        }
    }
}
