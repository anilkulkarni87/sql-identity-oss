import { APIError, apiRequest } from './client'

export interface SourceLineageSpec {
    table_id: string
    table_fqn: string
    entity_type: string
    entity_kind: string
    identifier_types: string[]
    mapped_attributes: string[]
}

export interface EntityKindSpec {
    entity_kind: string
    source_tables: string[]
    profile_count: number
    share: number
}

export interface AttributeSpec {
    name: string
    sql_type: string
    semantic_role: string
    is_pii_protected: boolean
    pii_reason?: string | null
    survivorship_strategy?: string | null
    source_priority: string[]
    contributing_sources: string[]
    row_group?: string | null
    fill_rate?: number | null
    conflict_rate?: number | null
    distinct_count?: number | null
    min_value?: unknown
    max_value?: unknown
    avg_value?: number | null
    top_values: Array<{ value: string; count: number; share: number }>
    description: string
}

export interface QualitySummary {
    total_profiles: number
    avg_completeness?: number | null
    profiles_with_conflicts: number
    conflict_rate?: number | null
    avg_confidence?: number | null
    multi_entity_clusters: number
    has_quality_table: boolean
    has_provenance_table: boolean
}

export interface LensSummary {
    lens_id: string
    include_types: string[]
    exclude_types: string[]
    source_filter: string[]
    has_materialized_profiles: boolean
}

export interface SemanticCatalog {
    schema_version: string
    generated_at: string
    dialect: string
    lens_id: string
    golden_table: string
    quality_table?: string | null
    provenance_table?: string | null
    clusters_table: string
    primary_key: string
    entity_kinds: EntityKindSpec[]
    sources: SourceLineageSpec[]
    lenses: LensSummary[]
    quality: QualitySummary
    attributes: AttributeSpec[]
    pii_excluded_columns: string[]
    recommended_quality_gates: {
        min_completeness?: number | null
        exclude_conflicts?: boolean
        min_confidence?: number | null
    }
}

export interface SemanticExportResponse {
    format: 'manifest' | 'snowflake' | 'databricks' | 'dbt'
    lens_id: string
    manifest?: Record<string, unknown>
    yaml?: string
    files?: Record<string, string>
}

export interface SemanticPublishResponse {
    status: string
    target_table: string
    statements_total: number
    statements?: string[]
    applied_count?: number
    warnings?: string[]
}

export interface SegmentDefinition {
    segment_id: string
    name: string
    description: string
    entity_kind?: string | null
    lens_id: string
    filter_sql: string
    min_completeness?: number | null
    exclude_conflicts: boolean
    min_confidence?: number | null
    is_active: boolean
    updated_at: string
}

export interface SegmentPreviewResult {
    segment_id?: string | null
    golden_table: string
    lens_id: string
    entity_kind?: string | null
    filter_sql: string
    gates: {
        min_completeness?: number | null
        exclude_conflicts: boolean
        min_confidence?: number | null
    }
    total_profiles: number
    matched_before_gates: number
    matched_after_gates: number
    match_rate: number
    excluded_by_completeness: number
    excluded_by_conflicts: number
    excluded_by_confidence: number
    avg_completeness?: number | null
    avg_confidence?: number | null
    entity_kind_breakdown: Array<{ entity_kind: string; count: number }>
}

export interface SegmentMaterializeResult {
    status: string
    segment_id: string
    target_table: string
    row_count: number
    preview: SegmentPreviewResult
}

export interface SegmentSuggestionItem {
    segment_id: string
    name: string
    description: string
    entity_kind?: string | null
    lens_id: string
    filter_sql: string
    min_completeness?: number | null
    exclude_conflicts: boolean
    min_confidence?: number | null
    rationale: string
    validation_status: 'valid' | 'rejected'
    validation_error?: string
    preview?: SegmentPreviewResult
}

export interface SegmentSuggestResponse {
    status: string
    prompt_id: string
    prompt_version: string
    lens_id: string
    golden_table: string
    pii_excluded_columns: string[]
    total_proposed: number
    valid_count: number
    saved_ids: string[]
    suggestions: SegmentSuggestionItem[]
}

async function fetchJson<T>(path: string, options: RequestInit = {}): Promise<T> {
    const res = await apiRequest(path, options)
    if (!res.ok) {
        let detail = `API error: ${res.status}`
        try {
            const payload = await res.json()
            if (payload && typeof payload.detail === 'string') {
                detail = payload.detail
            }
        } catch {
            // Keep default HTTP status message.
        }
        throw new APIError(res.status, detail)
    }
    return res.json() as Promise<T>
}

export const semanticApi = {
    getCatalog: (params: { lens_id?: string; max_categorical_values?: number; exclude_pii?: string } = {}) => {
        const qs = new URLSearchParams()
        if (params.lens_id) qs.set('lens_id', params.lens_id)
        if (params.max_categorical_values !== undefined) {
            qs.set('max_categorical_values', String(params.max_categorical_values))
        }
        if (params.exclude_pii) qs.set('exclude_pii', params.exclude_pii)
        const suffix = qs.toString() ? `?${qs.toString()}` : ''
        return fetchJson<SemanticCatalog>(`/semantic/catalog${suffix}`)
    },

    exportSpec: (params: {
        format: 'manifest' | 'snowflake' | 'databricks' | 'dbt'
        lens_id?: string
        database?: string
        catalog_name?: string
        schema?: string
        exclude_pii?: string
    }) => {
        const qs = new URLSearchParams({ format: params.format })
        if (params.lens_id) qs.set('lens_id', params.lens_id)
        if (params.database) qs.set('database', params.database)
        if (params.catalog_name) qs.set('catalog_name', params.catalog_name)
        if (params.schema) qs.set('schema', params.schema)
        if (params.exclude_pii) qs.set('exclude_pii', params.exclude_pii)
        return fetchJson<SemanticExportResponse>(`/semantic/export?${qs.toString()}`)
    },

    publishComments: (body: { lens_id?: string; apply_comments: boolean; exclude_pii?: string[] }) =>
        fetchJson<SemanticPublishResponse>('/semantic/publish', {
            method: 'POST',
            body: JSON.stringify(body),
        }),

    listSegments: (activeOnly = true) =>
        fetchJson<{ segments: SegmentDefinition[] }>(`/segments?active_only=${activeOnly ? 'true' : 'false'}`),

    createSegment: (body: {
        segment_id: string
        name?: string
        description?: string
        entity_kind?: string | null
        lens_id?: string
        filter_sql?: string
        min_completeness?: number | null
        exclude_conflicts?: boolean
        min_confidence?: number | null
    }) =>
        fetchJson<{ status: string; segment_id: string }>('/segments', {
            method: 'POST',
            body: JSON.stringify(body),
        }),

    previewSegment: (body: {
        segment_id?: string | null
        filter_sql?: string | null
        entity_kind?: string | null
        lens_id?: string | null
        min_completeness?: number | null
        exclude_conflicts?: boolean | null
        min_confidence?: number | null
    }) =>
        fetchJson<SegmentPreviewResult>('/segments/preview', {
            method: 'POST',
            body: JSON.stringify(body),
        }),

    materializeSegment: (segmentId: string) =>
        fetchJson<SegmentMaterializeResult>(`/segments/${encodeURIComponent(segmentId)}/materialize`, {
            method: 'POST',
        }),

    deleteSegment: (segmentId: string) =>
        fetchJson<{ status: string; action: string; segment_id: string }>(
            `/segments/${encodeURIComponent(segmentId)}`,
            { method: 'DELETE' },
        ),

    suggestSegments: (body: {
        goal: string
        lens_id?: string
        max_suggestions?: number
        save_valid?: boolean
    }) =>
        fetchJson<SegmentSuggestResponse>('/segments/suggest', {
            method: 'POST',
            body: JSON.stringify(body),
        }),
}
