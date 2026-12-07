//! Superficie HTTP de la API de scraping. Toda ruta exige `X-API-Key` vía el
//! extractor `ApiKey` en la firma del handler, SALVO `/health` (sonda pública
//! para balanceador/monitorización, como `/up`).

use larust_http::{Route, Router};

use crate::controllers::health_controller;
use crate::controllers::jobs_controller::{self, JobsController};
use crate::controllers::scrape_controller::ScrapeController;

pub fn routes() -> Router {
    Route::post("/scrape", ScrapeController::create_scrape)
        .post("/crawl", ScrapeController::create_crawl)
        .post("/map", ScrapeController::create_map)
        .get("/jobs", JobsController::index)
        .get("/jobs/{job_id}", JobsController::show)
        .delete("/jobs/{job_id}", JobsController::cancel)
        .get("/me", jobs_controller::me)
        .get("/health", health_controller::health)
}
