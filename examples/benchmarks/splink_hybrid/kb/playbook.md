# Resolved Entity Outreach & Governance Playbook

## Outreach Eligibility
- Use the `hybrid_splink` lens for exploratory analytics and audience sizing when probabilistic recall matters.
- Use the `strict_deterministic` lens when compliance workflows require exact identifier matches only.
- Always require `marketing_opt_in = TRUE` and k-anonymity floors (`min_k_anonymity >= 10`) for cohort reporting.

## Data Quality Expectations
- Review attribute conflict rates before launching state-level outreach campaigns.
- Never include PII-protected fields (names, dates of birth, SSNs) in aggregate reports or LLM prompts.
