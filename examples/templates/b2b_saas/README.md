# B2B SaaS Domain Rule Blueprint

Start from `idr bootstrap` to discover your CRM/enrichment tables, then apply the B2B-specific guardrails from [`config.yaml`](config.yaml).

## Why This Blueprint Adds Value

- **Free email domain exclusions:** Blocks `gmail.com`, `yahoo.com`, `outlook.com`, `hotmail.com`, and `icloud.com` so personal domains never collapse unrelated companies.
- **`person` vs `organization` isolation (`entity_kind`):** Resolves contacts/leads and company accounts in the same pipeline without accidentally cross-merging individuals with organizations.
- **Separate lenses:** `strict_contact` (`[EMAIL]`) for user/seat attribution vs `org_verified` (`[EIN, DOMAIN]`) for ABM/account rollups.

## Adapt to Your Own Tables in 3 Commands

```bash
export IDR_SCHEMA_PREFIX=idr_poc_
idr bootstrap -p snowflake --schema YOUR_B2B_SCHEMA -o my_b2b.yaml

# Merge entity_kind isolation, free-domain exclusions, and lenses from:
#   examples/templates/b2b_saas/config.yaml
idr config validate -f my_b2b.yaml --json
idr run -p snowflake --config my_b2b.yaml --mode FULL --dry-run
```
