# Security Policy

## Reporting a Vulnerability

Please do **not** open public GitHub issues for security vulnerabilities.

Instead, report vulnerabilities privately via **GitHub Security Advisories** (Repository → Security → Report a vulnerability) or email the maintainer listed in [pyproject.toml](pyproject.toml). Include:
- Affected component (`idr_core`, `idr_api`, `idr_mcp`, `idr_context`, or `idr_ui`)
- Version or commit SHA
- Minimal reproduction steps and expected impact

You can expect an initial acknowledgement within 72 hours.

---

## Supported Versions

| Version | Supported |
| --- | --- |
| `0.9.x` / `main` | Yes |
| `< 0.9.0` | No — please upgrade |

---

## Secure Deployment Checklist

`sql-identity-oss` is safe by default for local single-user workflows. Before exposing the API, UI, or remote MCP server on a shared network:

1. **Bind to loopback or sit behind a TLS-terminating reverse proxy:**
   - `docker-compose.yml`, `docker-compose.prod.yml`, and `docker-compose.enterprise.yml` all default published ports to `127.0.0.1`.
2. **Disable insecure dev auth and configure OIDC:**
   - Keep `IDR_ALLOW_INSECURE_DEV_AUTH=false` (default).
   - Set `IDR_AUTH_ISSUER`, `IDR_AUTH_AUDIENCE`, and `IDR_AUTH_JWKS_URL`.
   - Enable role enforcement with `IDR_ENFORCE_RBAC=true`. (Note: `require_write_access` always blocks explicit `viewer`/`readonly` roles, while users with *no* role claims are only rejected when `IDR_ENFORCE_RBAC=true`. In Databricks Apps and Snowflake SPCS managed runtimes, set `IDR_ADMIN_USERS` to a comma-separated list of admin emails/usernames; all other authenticated workspace users default to read-only `viewer` across both REST and remote `/mcp`.)
   - Startup fails closed if binding to a non-loopback host (`0.0.0.0`) with insecure dev auth enabled and no OIDC issuer configured.
3. **Keep remote `/mcp` disabled unless authenticated:**
   - Remote Streamable HTTP `/mcp` is **disabled by default** (`IDR_ENABLE_REMOTE_MCP=false`).
   - When enabled, `/mcp` runs behind `MCPAuthMiddleware` and scopes adapters strictly per authenticated user (no cross-user adapter fallback).
   - Prefer `stdio` MCP (`idr-mcp` / `idr-context mcp`) for local desktop clients.
4. **Enforce Zero-PII & non-optional remote masking:**
   - Remote LLM endpoints (`openai`, `anthropic`, `gemini`, remote `openai_compatible`) **always** enforce PII masking; `mask_pii=false` is rejected with HTTP 400.
   - Cloud metadata / link-local SSRF targets (`169.254.169.254`, `metadata.google.internal`, `fe80::/10`) are rejected in `base_url`.
   - For regulated workloads, use local Ollama or in-warehouse LLMs (`snowflake` Cortex, `databricks` `ai_query`, `bigquery` `ML.GENERATE_TEXT`).
5. **Credential discovery & warehouse access:**
   - `GET /api/setup/discovered-connections` passes through `require_write_access` (strictly admin/operator-only when `IDR_ENFORCE_RBAC=true`), allow-lists non-secret metadata fields, and binds TTL-limited `discovery_id` handles to the requesting user.
   - Use least-privilege warehouse roles scoped strictly to configured source tables and `idr_meta` / `idr_work` / `idr_out`.
6. **Right-to-be-Forgotten (GDPR/CCPA):**
   - `PrivacyManager.forget()` cascades across core tables, lens tables (`golden_profiles_<lens>`), provenance/quality tables, grouped state tables, materialized segments, `evaluation_sample`, and `skipped_identifier_groups`.
   - Failures fail closed (`status = "FAILED"`, webhook suppressed, errors returned and logged to `idr_meta.privacy_audit_log`).
   - Production `manage_identity_override` and `forget_entity_identity` MCP tools always default to `dry_run=True` and require a single-use confirmation token bound to the exact target parameters.

---

## Known Limitations / Architectural Scope

- Default session storage is in-memory; configure a shared store (`IDR_SESSION_STORE_CLASS`) for multi-worker deployments.
- Automated PII masking on unstructured text is defense-in-depth alongside typed Zero-PII serializers and catalog/governance tag shielding (`idr_core/pii_governance.py`). Do not assume regex masking alone guarantees zero leakage of arbitrary free-text names or custom IDs sent to third-party LLM APIs.
- Review [docs/ai-configuration-and-review.md](docs/ai-configuration-and-review.md) and [docs/configuration-and-governance.md](docs/configuration-and-governance.md) for the exact AI data boundary.
