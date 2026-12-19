# Voter Registry Governance Policy (Zero-PII Template)

- **Entity kind isolation:** Individual voter records live under `entity_kind: person` and are matched strictly without exposing `ncid` ground truth.
- **Strict deterministic lens (`strict_deterministic`):** Use for compliance audits and high-precision counts requiring exact agreement on name, birth year, and address/ZIP (`NAME_YOB_ZIP`, `NAME_YOB_ADDR`).
- **Hybrid temporal lens (`hybrid_splink`):** Use for longitudinal continuity analytics (address moves, marriage surname changes, typo recovery) powered by Splink EM scored edges (`SPLINK_PROB`) bounded by `min_score` and `max_degree`.
- **PII auto-shielding:** Matching identifier columns (`first_name`, `last_name`, `birth_year`, `zip_code`, `res_street_address`) are automatically shielded from `idr_context` LLM queries.
- **Aggregate privacy floor:** County-level metrics enforce `min_k_anonymity=25` through `idr_context`.
