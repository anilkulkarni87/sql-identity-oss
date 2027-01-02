# Historical Figures Identity Governance Playbook

## Matching & Lens Policy
- Use the `strict_deterministic` lens when downstream workflows require exact `COMPOSITE_EXACT` agreement across `first_name + surname + dob`, `first_name + surname + postcode_fake`, or `surname + dob + birth_place`.
- Use the `hybrid_splink` lens for analytical cohort sizing by `occupation` when probabilistic recall across typos and missing fields is required.

## Privacy & Cohort Reporting
- Enforce k-anonymity floors (`min_k_anonymity >= 10`) on aggregate `occupation` cohort metrics.
- Never expose `first_name`, `surname`, `dob`, or `postcode_fake` in aggregate reports or LLM prompts.
