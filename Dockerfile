# Multi-stage: build con caché de dependencias -> runtime mínimo.
# Mismo patrón del proyecto hermano apiv2.reigreengroup.com (Coolify):
# binario estático, usuario sin privilegios, APP_HOST=0.0.0.0.

FROM rust:1-slim-bookworm AS builder
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends pkg-config && rm -rf /var/lib/apt/lists/*
# Cachear dependencias compilando un stub primero.
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src && printf 'fn main() {}' > src/main.rs && touch src/lib.rs && cargo build --release && rm -rf src
COPY . .
RUN cargo build --release

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* \
    && useradd --system --create-home --uid 10001 app
WORKDIR /app
COPY --from=builder /app/target/release/scraping-api /app/scraping-api
RUN mkdir -p /app/storage/logs /app/database && chown -R app:app /app
USER app
ENV APP_ENV=production APP_PORT=8000 APP_HOST=0.0.0.0 LOG_CHANNEL=stdout
EXPOSE 8000
# serve() y queue:work() crean las tablas propias al arrancar (idempotente).
CMD ["/app/scraping-api"]
