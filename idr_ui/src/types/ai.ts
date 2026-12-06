export interface WarehouseAIMeta {
    platform: string | null
    provider_label: string
    title: string
    subtitle: string
    badge: string
    engine: string
    default_model: string
    placeholder: string
    hint: string
    requires_explicit_model: boolean
}

export interface AIConfigResponse {
    provider: string
    enabled: boolean
    model: string
    base_url: string
    has_api_key: boolean
    is_local: boolean
    mask_pii: boolean
    platform?: string | null
    warehouse_locked?: boolean
    allowed_providers?: string[]
    warehouse_meta?: WarehouseAIMeta
}

export interface WarehouseModelsResponse {
    platform: string | null
    models: string[]
    source: 'live' | 'curated' | 'none'
    default_model: string
    note?: string
}
