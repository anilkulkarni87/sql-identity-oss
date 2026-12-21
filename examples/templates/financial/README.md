# Financial Services Domain Rule Blueprint

Start from `idr bootstrap` to inspect your own account/KYC tables, then apply the financial compliance guardrails from [`config.yaml`](config.yaml).

## Why This Blueprint Adds Value

- **Pre-hashed sensitive IDs (`source_is_hashed: true`):** Preserves upstream SHA-256 SSN/tax ID digests without double-hashing them.
- **Tight `max_group_size` caps:** Restricts `SSN` groups to `10` and `ACCOUNT_ID` groups to `50` so placeholder or joint-account keys cannot collapse unrelated customers.
- **KYC-first survivorship (`PRIORITY` / `PRIORITY_RECENCY`):** Verified KYC `legal_name` and `kyc_status` always beat unverified account-system values.
- **Compliance vs fraud lenses:** `kyc_verified` (`[SSN, ACCOUNT_ID]`) for regulatory reporting vs `counterparty_network` (`[SSN, ACCOUNT_ID, EMAIL, PHONE]`) for risk/fraud signals.

## Adapt to Your Own Tables in 3 Commands

```bash
export IDR_SCHEMA_PREFIX=idr_poc_
idr bootstrap -p snowflake --schema YOUR_FINANCE_SCHEMA -o my_finance.yaml

# Merge source_is_hashed, SSN guardrails, exclusions, and KYC survivorship from:
#   examples/templates/financial/config.yaml
idr config validate -f my_finance.yaml --json
idr run -p snowflake --config my_finance.yaml --mode FULL --dry-run
```
