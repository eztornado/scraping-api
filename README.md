# scraping-api

Microservicio REST de scraping en **Rust (framework Larust 0.10)**, al estilo
del microservicio OCR (`ocr.reigreengroup.com`): usuarios autenticados por API
key, órdenes asíncronas con cola + worker y polling del resultado. El motor de
scraping es **Firecrawl self-hosted** (dockerizado, solo red interna).

## Arquitectura

```
 Cliente (X-API-Key)
   │  POST /api/scrape  →  {job_id, check_url}          API (Larust/Rust)
   │                                                     │
   │  GET /api/jobs/{job_id}  ← polling / webhook        │ INSERT scrape_jobs (MariaDB)
   ▼                                                     ▼
                                                  worker (`queue:work`)
                                                          │ HTTP (Bearer FIRECRAWL_API_KEY)
                                                          ▼
                                   firecrawl:3002 ── redis · rabbitmq · nuq-postgres
                                          └── playwright-service (navegador real)
```

* La **API** valida la clave (`X-API-Key`, hash SHA-256 en `api_keys`),
  aplica rate limit por clave y encola la orden en `scrape_jobs`.
* El **worker** reclama jobs con claim optimista por id, los ejecuta contra
  Firecrawl, **normaliza el resultado** al formato estándar y guarda la fila
  `completed` (con reintentos con backoff hasta `max_tries`).
* Los jobs `processing` huérfanos (worker caído) se reencolan tras
  `WORKER_STALE_PROCESSING_SECS` solo si les quedan intentos (medidos sobre
  el claim en `reserved_at`); con los intentos agotados pasan a `failed`.
  Los UPDATEs de resultado exigen el claim activo: un worker que perdió el
  claim descarta su resultado y no dispara webhook (sin doble ejecución).
* Si la orden trae `webhook_url`, el worker hace POST del resumen al terminar.

## Respuesta estandarizada

TODOS los endpoints responden el mismo envoltorio:

```json
{ "status": "success", "data": { ... }, "message": "" }
{ "status": "error",   "data": null | {campo:[errores]}, "message": "..." }
```

El `data.result` de un job (igual para `scrape`, `crawl` y `map`):

```json
{
  "job_id": "uuid",
  "type": "scrape",
  "url": "https://ejemplo.com",
  "status": "completed",
  "documents": [
    {
      "url": "https://ejemplo.com",
      "status_code": 200,
      "title": "…", "description": "…", "language": "es",
      "markdown": "…", "html": "…", "raw_html": null,
      "links": ["…"], "screenshot": null, "actions": null,
      "metadata": { "…": "metadata completo del motor" }
    }
  ],
  "crawl_info": null,
  "error": null
}
```

Para `crawl`, `crawl_info` lleva `{crawl_id, total, completed, pages,
credits_used}` y `documents` contiene una página por elemento. Para `map`,
`documents` son entradas mínimas `{url, title, description}` (sin render).

## Endpoints

| Método | Ruta | Autenticación | Descripción |
| --- | --- | --- | --- |
| POST | `/api/scrape` | `X-API-Key` | Scrape de UNA página |
| POST | `/api/crawl` | `X-API-Key` | Crawl multi-página de un sitio |
| POST | `/api/map` | `X-API-Key` | Descubrimiento de URLs (sin render) |
| GET | `/api/jobs` | `X-API-Key` | Listado paginado (`page`, `per_page`, `status`, `type`) |
| GET | `/api/jobs/{job_id}` | `X-API-Key` | Estado + resultado estandarizado |
| DELETE | `/api/jobs/{job_id}` | `X-API-Key` | Cancelar un job encolado (409 si no está `queued`) |
| GET | `/api/me` | `X-API-Key` | Datos y uso de la clave llamante |
| GET | `/api/health` | pública | BD, motor y cola (200/503), cacheada `HEALTH_CACHE_SECS` |
| GET | `/up` | pública | Sonda HTML del framework |

Cuerpo de creación de una orden:

```json
{
  "url": "https://ejemplo.com",
  "options": { "formats": ["markdown", "html", "links"], "onlyMainContent": true },
  "webhook_url": "https://mi-app.com/webhooks/scraping",
  "max_tries": 3
}
```

* `options` pasa por una **whitelist** por tipo de orden antes de llegar al
  motor (solo claves conocidas de Firecrawl v1; para `crawl` las opciones de
  scrape van dentro de `scrapeOptions`). Claves desconocidas se descartan.
* `formats` válidos: `markdown`, `html`, `rawHtml`, `links`, `screenshot`,
  `screenshot@fullPage`. Por defecto: `["markdown", "links"]`.
* `url` y `webhook_url` deben ser http(s) PÚBLICOS (anti-SSRF): se rechaza
  `localhost`, hosts internos (`.local`, `.internal`, `.svc`, …), nombres sin
  punto (servicios de la red docker) e IPs privadas/reservadas
  (loopback, `10/8`, `172.16/12`, `192.168/16`, `169.254/16`, CGNAT, IPv6
  ULA/link-local). 422 si no cumplen.
* Respuesta inmediata (200): `data = {job_id, type, status: "queued", url,
  check_url}`.

## Gestión de API keys (CLI)

```bash
./scraping-api keys:create "Integración CRM" --rate-limit=120   # imprime la clave UNA vez
./scraping-api keys:list
./scraping-api keys:revoke 2      # active=0
./scraping-api keys:activate 2
./scraping-api keys:delete 2
```

Solo se guarda el SHA-256 de la clave (+ prefijo visible de 12 caracteres para
el listado y el log). La clave en claro no vuelve a aparecer.

Otros comandos: `serve` (default), `migrate`, `migrate:fresh`,
`queue:work [--once]`, `route:list`.

## Ejemplo de flujo completo

```bash
KEY=sk_xxx
curl -s -X POST http://localhost:8000/api/scrape \
  -H "X-API-Key: $KEY" -H "Content-Type: application/json" \
  -d '{"url":"https://ejemplo.com","options":{"formats":["markdown"]}}'
# → {"status":"success","data":{"job_id":"…","check_url":"…/api/jobs/…",…},"message":"Orden de scraping encolada"}

curl -s -H "X-API-Key: $KEY" http://localhost:8000/api/jobs/<job_id>
# → status "queued" → "processing" → "completed" con data.result.documents[]
```

Errores típicos: 401 sin/clave inválida, 422 validación (url, formats,
limit), 429 rate limit superado, 404 job ajeno o inexistente, 409 cancelación
de un job no encolado.

## Despliegue en Coolify

1. Crear recurso **Docker Compose** apuntando a este repo y rama.
2. Definir en la UI de variables (o `.env` del stack):
   * `FIRECRAWL_API_KEY` — obligatoria; generar con `openssl rand -hex 24`.
     Se inyecta en `api`/`worker` (FIRECRAWL_API_KEY) y en `firecrawl`
     (TEST_API_KEY): los tres contenedores deben compartir el mismo valor.
   * `APP_URL` — URL pública asignada por Coolify (construye los `check_url`).
   * `DB_PASSWORD`, y opcionalmente `WORKER_*`, `FIRECRAWL_*`, `LOG_*`
     (ver `.env.example` para el catálogo completo con defaults).
3. Publicar solo el servicio `api` (puerto 8000). Firecrawl, redis, rabbitmq
   y nuq-postgres NO exponen puerto al host: solo red interna `backend`.
4. La primera petición tras `up` crea las tablas (idempotente); crear la
   primera clave con el CLI: `docker exec <api> ./scraping-api keys:create "primera"`.

## Desarrollo local

```bash
cp .env.example .env                     # rellenar DB_* y FIRECRAWL_API_KEY
cargo run -- migrate                     # tablas (o deja que serve las cree)
cargo run -- keys:create "dev"
cargo run -- serve                       # API en APP_HOST:APP_PORT
cargo run -- queue:work                  # worker (otra terminal)
cargo run -- queue:work --once           # procesa UN job (evidencias/pruebas)
cargo test                               # 21 tests de unidad (sin BD)
docker compose up                        # pila completa con motor real
```

## Estructura (estilo Laravel/Larust, patrón del proyecto hermano apiv2)

```
config/    app.rs (env→config), database.rs (MySQL/sqlite)
routes/    api.rs (superficie HTTP), web.rs (raíz informativa)
src/       lib.rs (bootstrap + serve con APP_HOST), main.rs (CLI artisan)
app/
  Http/Controllers/   scrape_controller (crear órdenes), jobs_controller
                      (listar/detalle/cancelar/me), health_controller
  Jobs/               mod.rs (cola: claim optimista, reintentos, webhook),
                      run_scrape.rs (orden → motor → resultado estándar)
  Services/           firecrawl.rs (cliente /v1 + whitelist + normalización)
  Support/            response (envoltorio), db (pool+esquema), auth
                      (ApiKey extractor + rate limit), logging (Monolog), input
```

## Decisiones técnicas (Issue #1)

* **Firecrawl `2.10.19`** (imagen precompilada `ghcr.io/firecrawl/firecrawl`):
  última versión con tags publicados en GHCR al crear el proyecto; el compose
  usa `harness.js --start-docker` como el compose upstream de esa revisión.
* **MariaDB 11** para la cola: el claim optimista exige BD con locking
  concurrente fiable (SQLite no) y el equipo ya opera MariaDB.
* **Sin Redis para NUESTRA cola**: la cola es la propia tabla `scrape_jobs`
  (patrón `v2_jobs` del hermano); el Redis del stack es exclusivo del motor.
* El worker conserva las filas `completed` (la fila es el objeto de dominio
  con su resultado, desviación consciente del driver `database` de Laravel).
