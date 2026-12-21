# Retail Domain Rule Blueprint

Start from `idr bootstrap` to map your own table and column names automatically, then apply the retail-specific modeling decisions from [`config.yaml`](config.yaml) that schema profiling alone cannot infer.

## Why This Blueprint Adds Value

- **`PRIMARY` vs `EVENT` separation:** Transaction/POS tables (`store_pos`) link customers via `EMAIL`/`PHONE`/`LOYALTY_ID` without polluting golden profile attribute survivorship or inflating `subject_fanout`.
- **Two lenses in one warehouse pass:**
  - `strict_person` (`[LOYALTY_ID, EMAIL]`) for login, loyalty balance, and GDPR workflows.
  - `household` (`[LOYALTY_ID, EMAIL, PHONE]`, capped at `max_group_size: 25`) for marketing reach and attribution.
- **Canonicalization & guardrails:** Uses `ALPHANUMERIC_UPPER` for loyalty cards, `EMAIL_STANDARD` for Gmail dot normalization, `PHONE_US_10`, and `use_default_exclusions: true` plus disposable domains.

## Adapt to Your Own Tables in 3 Commands

```bash
export IDR_SCHEMA_PREFIX=idr_poc_
idr bootstrap -p snowflake --schema YOUR_RETAIL_SCHEMA -o my_retail.yaml

# Copy the rules, exclusions, lenses, and survivorship patterns from:
#   examples/templates/retail/config.yaml
idr config validate -f my_retail.yaml --json
idr run -p snowflake --config my_retail.yaml --mode FULL --dry-run
```
