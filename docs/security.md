---
title: Security Architecture & Deployment Checklist
---

# Security Architecture & Deployment Checklist

`sql-identity-oss` is hardened for local single-user workflows by default. Before exposing the FastAPI server, React UI, or remote `/mcp` endpoint on a shared or production network, configure the controls below.

> **Release Note:** All security controls described on this page (`PyJWT[crypto]`, `IDR_ENFORCE_RBAC`, `IDR_TRUSTED_PROXIES`, opt-in authenticated `/mcp`, SSRF blocking, fail-closed RTBF, and loopback Compose defaults) ship in **`v0.9.0`**.

For private vulnerability reporting, supported versions, and acknowledgements, see [`SECURITY.md`](https://github.com/anilkulkarni87/sql-identity-oss/blob/main/SECURITY.md) on GitHub.

---

## 1. Authentication, Strict OIDC & Startup Guard

- **`PyJWT[crypto]` Verification (`idr_api/dependencies.py`)**: Replaces legacy `python-jose` with `PyJWT[crypto]` (`RS256`/JWK via JWKS caching) and strictly validates `aud`, `iss`, `exp`, and `sub` claims.
  - Tokens missing an `aud` claim are rejected with HTTP `401`.
  - The bundled Keycloak evaluation realm (`deployment/keycloak/idr-realm.json`) includes an `oidc-audience-mapper` (`idr-audience`) on client `idr-web` so access tokens emit `aud: "account"`.
- **Fail-Closed Defaults**:
  - `IDR_ALLOW_INSECURE_DEV_AUTH` defaults to `false`.
  - When `IDR_AUTH_ISSUER` is unset and dev auth is off, API endpoints fail closed with HTTP `503`.
  - `validate_startup_security()` refuses to start on non-loopback hosts (e.g. `0.0.0.0`) when `IDR_ALLOW_INSECURE_DEV_AUTH=true` and no OIDC issuer is configured (unless overridden via the explicitly unsafe `IDR_ALLOW_PUBLIC_DEV_AUTH=true`).

---

## 2. RBAC & Databricks Apps Trusted Proxy Allow-List

- **Role Enforcement (`IDR_ENFORCE_RBAC`)**:
  - `require_write_access` **always** blocks explicit read-only roles (`viewer`, `read_only`, `readonly`, `idr-viewer`).
  - Users carrying *no* role claims or unknown roles are blocked only when `IDR_ENFORCE_RBAC=true`. Enable `IDR_ENFORCE_RBAC=true` in every shared environment so write endpoints strictly require `admin`, `operator`, `idr-admin`, `idr-operator`, or `write`.
- **Databricks Apps & Snowflake SPCS Managed Runtimes (`IDR_TRUSTED_PROXIES`, `IDR_ADMIN_USERS`)**:
  - When `DATABRICKS_APP_NAME` is set, `get_current_user()` authenticates via platform-forwarded `x-forwarded-email` / `x-forwarded-preferred-username` / `x-forwarded-user` headers. When running inside Snowflake SPCS (`SNOWFLAKE_HOST` + `/snowflake/session/token`), it authenticates via `Sf-Context-Current-User`.
  - Set `IDR_TRUSTED_PROXIES` to a comma-separated list of allowed proxy IPs/CIDRs. When left empty, forwarded headers are accepted from **any** source IP, so configuring `IDR_TRUSTED_PROXIES` is required whenever the app could be reached outside a strictly isolated platform proxy.
  - **Least-privilege allowlist (Option B):** When `IDR_ENFORCE_RBAC=true`, only identities listed in `IDR_ADMIN_USERS` (comma-separated, case-insensitive) receive the `admin` role; every other authenticated workspace user defaults to read-only `viewer` across both REST endpoints and remote `/mcp` mutating tools. When `IDR_ENFORCE_RBAC=false`, managed-app users default to `admin` for zero-config dev/POC ergonomics.

---

## 3. Remote `/mcp` Opt-In & Per-User Scoping

- **Disabled by Default**: The Streamable HTTP `/mcp` mount in FastAPI is off unless you explicitly set `IDR_ENABLE_REMOTE_MCP=true`.
- **`MCPAuthMiddleware` & Per-User Isolation (`idr_api/mcp_auth.py`)**:
  - When enabled, every HTTP request to `/mcp` passes through `deps.get_current_user()`.
  - The authenticated user key is bound via `CURRENT_MCP_USER_KEY` (`ContextVar`), and `get_scoped_mcp_adapter()` resolves only that user's adapter—there is no cross-user fallback to another user's warehouse connection.
- **Two-Step Destructive Tool Guardrails**:
  - `forget_entity_identity` and `manage_identity_override` (plus `materialize_governed_segment` in `idr_context`) default to `dry_run=True` and require a single-use `confirmation_token` bound to the exact target parameters before mutating warehouse state.
- **Local Desktop Recommendation**: Prefer `stdio` transport (`idr mcp` or `idr-context mcp`) for local IDE/desktop clients so no network port is opened.

---

## 4. Rate Limiting & Security Headers

- **`InMemoryRateLimitMiddleware`**: Per-client-IP sliding-window rate limiter defaulting to `300` requests/minute (`IDR_RATE_LIMIT_PER_MINUTE`), returning HTTP `429` with `Retry-After`. Exempts `/api/health` and `/metrics` so orchestrator probes and Prometheus scrapes remain reliable.
- **`SecurityHeadersMiddleware`**: Adds baseline response headers without overriding existing route headers:
  - `X-Content-Type-Options: nosniff`
  - `X-Frame-Options: DENY`
  - `Referrer-Policy: strict-origin-when-cross-origin`
  - `Permissions-Policy: camera=(), microphone=(), geolocation=()`

---

## 5. Credential Discovery Lockdown

- `GET /api/setup/discovered-connections` is gated by `require_write_access` (strictly admin/operator-only when `IDR_ENFORCE_RBAC=true`).
- Responses return an **allow-listed** set of non-secret metadata only—raw passwords, tokens, and private keys are never serialized back to browsers.
- Each discovered profile receives a TTL-limited `discovery_id` handle **bound to the requesting user** so one user cannot redeem another user's discovered credentials.

---

## 6. Mandatory Remote PII Masking & SSRF Protection

- **Non-Optional Remote Masking**: Remote LLM providers (`openai`, `anthropic`, `gemini`, and remote `openai_compatible` endpoints) **always** enforce PII masking. Passing `mask_pii=false` to `POST /api/ai/config` for a non-local endpoint is rejected with HTTP `400`.
- **SSRF Guard (`validate_llm_base_url`)**: Blocks link-local, loopback (when inappropriate), and cloud metadata targets (`169.254.169.254`, `metadata.google.internal`, `fe80::/10`), including DNS resolution checks, on both `/api/ai/config` and `GET /api/ai/ollama/models?base_url=...`.
- **Defense in Depth**: Automated regex/JSON masking complements typed Zero-PII serializers and warehouse catalog tag shielding (`idr_core/pii_governance.py`). For regulated workloads, prefer local Ollama or in-warehouse models (Snowflake Cortex, Databricks `ai_query`, BigQuery `ML.GENERATE_TEXT`).

---

## 7. Fail-Closed GDPR / CCPA Erasure (RTBF)

- `PrivacyManager.forget()` cascades across core graph tables, lens membership/cluster/profile tables (`golden_profiles_<lens>`), provenance/quality tables, grouped outputs, materialized segments (`idr_out.segment_*`), `evaluation_sample`, and `skipped_identifier_groups`.
- Any deletion error **fails closed**: the audit log records `status = "FAILED"`, the `privacy.erasure_completed` webhook is **not** fired, and server-side logs capture exception details while audit responses return sanitized static failure labels.
- Suppressed SHA-256 entity key hashes in `idr_meta.privacy_suppression` block re-ingestion on subsequent pipeline runs.

---

## 8. Loopback Docker Compose Defaults & Enterprise Stack

- `docker-compose.yml`, `docker-compose.prod.yml`, and `docker-compose.enterprise.yml` all bind published host ports to `${IDR_BIND_HOST:-127.0.0.1}` by default.
- Default evaluation passwords in `docker-compose.enterprise.yml` are parameterized via `KEYCLOAK_ADMIN_PASSWORD` and `GF_SECURITY_ADMIN_PASSWORD`—override both before any shared or non-loopback deployment.
- Terminate TLS at a reverse proxy (Caddy, Nginx, ALB/Ingress) if setting `IDR_BIND_HOST=0.0.0.0`.

### Enterprise Local Stack (`docker-compose.enterprise.yml`)

```bash
KEYCLOAK_ADMIN_PASSWORD=change-me \
GF_SECURITY_ADMIN_PASSWORD=change-me \
docker compose -f docker-compose.enterprise.yml up -d --build
```

| Service | Default Local URL | Purpose |
| :--- | :--- | :--- |
| **IDR UI** | `http://127.0.0.1:3000` | React Workbench UI (Keycloak evaluation user `test` / `test`) |
| **IDR API** | `http://127.0.0.1:8000/docs` | FastAPI OpenAPI / Swagger & Prometheus `/metrics` |
| **Keycloak** | `http://127.0.0.1:8080` | OIDC Identity Provider (`deployment/keycloak/idr-realm.json`) |
| **Grafana** | `http://127.0.0.1:3001` | Pre-provisioned IDR metrics dashboard |
| **Prometheus** | `http://127.0.0.1:9090` | Metrics scraper targeting `http://api:8000/metrics` |
| **Redis** | `redis://127.0.0.1:6379/0` | Distributed session lease backend (`IDR_SESSION_STORE_CLASS`) |

---

## 9. Security & Auth Environment Variables

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `IDR_AUTH_ISSUER` | `""` | Expected OIDC token `iss` claim; required for production auth. |
| `IDR_AUTH_AUDIENCE` | `"account"` | Expected OIDC token `aud` claim (strictly verified by PyJWT). |
| `IDR_AUTH_JWKS_URL` | `""` | Optional explicit JWKS URL (defaults to `<issuer>/protocol/openid-connect/certs`). |
| `IDR_AUTH_JWKS_TTL_SECONDS` | `"300"` | JWKS public key cache TTL in seconds. |
| `IDR_AUTH_JWKS_HTTP_TIMEOUT_SECONDS` | `"5"` | HTTP timeout when fetching JWKS keys. |
| `IDR_ALLOW_INSECURE_DEV_AUTH` | `"false"` | Permit local unauthenticated dev user on loopback hosts only. |
| `IDR_ENFORCE_RBAC` | `"false"` | Set `"true"` to reject users with missing or unknown role claims on write routes (and enforce `IDR_ADMIN_USERS` in managed apps). |
| `IDR_ADMIN_USERS` | `""` | Comma-separated emails/usernames (case-insensitive) granted `admin` role in Databricks Apps & Snowflake SPCS when `IDR_ENFORCE_RBAC=true`; all other users receive `viewer`. |
| `IDR_TRUSTED_PROXIES` | `""` | Comma-separated IPs/CIDRs trusted to supply forwarded identity headers in Databricks Apps & Snowflake SPCS mode. |
| `IDR_ENABLE_REMOTE_MCP` | `"false"` | Set `"true"` to mount authenticated, per-user-scoped Streamable HTTP `/mcp`. |
| `IDR_RATE_LIMIT_PER_MINUTE` | `"300"` | Per-IP HTTP rate limit (`0` disables; `/api/health` and `/metrics` exempt). |
| `IDR_BIND_HOST` | `"127.0.0.1"` | Host interface binding for published Docker Compose ports. |
| `IDR_CONNECTION_IDLE_TTL_SECONDS` | `"3600"` | Per-user idle connection timeout. |
| `IDR_LLM_MASK_PII` | `"true"` (forced remote) | Defense-in-depth PII masking for LLM requests (cannot be disabled for remote endpoints). |
| `IDR_PII_ACCESS` | `"masked"` | Controls masking in MCP tool outputs (`"masked"` default; `"full"` explicit opt-in). |
| `IDR_SESSION_STORE_CLASS` | In-memory | Set to `idr_enterprise.session_store.RedisConnectionSessionStore` for multi-worker deployments. |
| `IDR_REDIS_URL` | `""` | Redis connection URL for `RedisConnectionSessionStore`. |
| `IDR_REDIS_NAMESPACE` | `""` | Redis key prefix for distributed session leases. |
| `IDR_SESSION_SECRET_KEY` | `""` | Optional 32-byte URL-safe base64 key (or passphrase derived via SHA-256) enabling Fernet encryption for warehouse credentials in Redis; when omitted, secret fields are stripped before writing. |
