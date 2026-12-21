# Healthcare Domain Rule Blueprint

Start from `idr bootstrap` to discover your own EHR/claims schemas, then apply the healthcare-specific modeling guardrails from [`config.yaml`](config.yaml).

## Why This Blueprint Adds Value

- **Facility-scoped MRNs (`issuer`):** Two hospitals often assign the same numeric MRN (`1042`) to different people. Mapping `issuer: facility_id` scopes keys as `FACILITY_A|1042` before hashing so unrelated patients never collide.
- **`entity_kind` isolation:** Keeps `patient` and `provider` graphs strictly separated so a physician who is also a patient never cross-merges across entity kinds.
- **Clinical vs outreach lenses:**
  - `clinical_strict` (`[MRN, NPI]`) for high-precision clinical identity boundaries.
  - `care_outreach` (`[MRN, EMAIL, PHONE]`, tight `max_group_size: 15`) for care coordination without collapsing households.
- **Internal email & temp MRN exclusions:** Drops shared hospital inboxes and placeholder `UNKNOWN%` MRNs.

> **HIPAA Note:** Keep `IDR_PII_ACCESS=masked` (default), use `source_is_hashed: true` if upstream identifiers are already SHA-256 hashed, and always validate changes with `--dry-run` first.

## Adapt to Your Own Tables in 3 Commands

```bash
export IDR_SCHEMA_PREFIX=idr_poc_
idr bootstrap -p snowflake --schema YOUR_CLINICAL_SCHEMA -o my_health.yaml

# Merge issuer scoping, entity_kind, exclusions, and lenses from:
#   examples/templates/healthcare/config.yaml
idr config validate -f my_health.yaml --json
idr run -p snowflake --config my_health.yaml --mode FULL --dry-run
```
