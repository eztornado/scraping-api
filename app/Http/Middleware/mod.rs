// La autenticación se aplica con el extractor `ApiKey`
// (`app/Support/auth.rs`) en la firma de cada handler, no con middleware:
// cada endpoint declara su requisito de autenticación de forma explícita
// (patrón del proyecto hermano). El middleware `request_context` del log va
// montado como capa axum en `lib.rs`.
