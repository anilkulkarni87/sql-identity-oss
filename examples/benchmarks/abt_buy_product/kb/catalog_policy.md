# Product Catalog Canonicalization Policy

- **Entity kind isolation:** Product SKUs live under `entity_kind: product` so catalog identifiers never collide with person or organization graphs.
- **Strict SKU lens (`strict_sku`):** Use for automated pricing reconciliation and MAP enforcement where only exact manufacturer model tokens (`SKU_TOKEN`, `BRAND_MODEL`) are permitted.
- **Hybrid catalog lens (`hybrid_text_sim`):** Use for storefront search deduplication, assortment coverage analytics, and competitive benchmarking where unstructured text similarity (`TEXT_SIM`) recovers titles that omit or reformat model codes.
- **Price conflict governance:** Retain provenance across Abt and Buy listings; report conflicting prices via `golden_profile_quality` rather than silently overwriting source listings.
- **Aggregate analytics floor:** Brand-level catalog metrics enforce `min_k_anonymity=5` (minimum distinct products per brand bucket) when queried through `idr_context`.
