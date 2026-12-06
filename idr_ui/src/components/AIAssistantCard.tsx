import { useEffect, useState } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { Bot, Loader2, Shield } from 'lucide-react'
import { api } from '../api/client'
import { useToast } from './Toast'
import { CustomSelect } from './CustomSelect'
import type { WarehouseAIMeta } from '../types/ai'

interface AIAssistantCardProps {
    platform?: string | null
    connected?: boolean
}

const CLOUD_PLATFORMS = new Set(['databricks', 'snowflake', 'bigquery'])

const FALLBACK_META: Record<string, WarehouseAIMeta> = {
    databricks: {
        platform: 'databricks',
        provider_label: 'Databricks Models (ai_query)',
        title: 'AI Assistant — Databricks Models',
        subtitle: 'Executes inside Databricks SQL via ai_query() with zero external data egress',
        badge: 'Databricks Native (Zero Egress)',
        engine: 'ai_query',
        default_model: 'system.ai.meta-llama-3-3-70b-instruct',
        placeholder: 'system.ai.meta-llama-3-3-70b-instruct',
        hint: 'Select a Unity Gateway model service (system.ai.*, <catalog>.<schema>.<service>) or provider target (<catalog>.<schema>.<service>/<model>).',
        requires_explicit_model: false,
    },
    snowflake: {
        platform: 'snowflake',
        provider_label: 'Snowflake Cortex (COMPLETE)',
        title: 'AI Assistant — Snowflake Cortex',
        subtitle: 'Executes inside Snowflake via SNOWFLAKE.CORTEX.COMPLETE() with zero external data egress',
        badge: 'Snowflake Cortex (Zero Egress)',
        engine: 'SNOWFLAKE.CORTEX.COMPLETE',
        default_model: 'llama3.1-8b',
        placeholder: 'llama3.1-8b',
        hint: 'Select a Snowflake Cortex model available in your account region.',
        requires_explicit_model: false,
    },
    bigquery: {
        platform: 'bigquery',
        provider_label: 'BigQuery ML / Vertex AI (ML.GENERATE_TEXT)',
        title: 'AI Assistant — BigQuery ML',
        subtitle: 'Executes inside BigQuery via ML.GENERATE_TEXT() with zero external data egress',
        badge: 'BigQuery ML (Zero Egress)',
        engine: 'ML.GENERATE_TEXT',
        default_model: '',
        placeholder: 'my_project.my_dataset.gemini_flash',
        hint: 'Pick a REMOTE BigQuery ML model or enter `<project>.<dataset>.<model>`.',
        requires_explicit_model: true,
    },
}

const FLEXIBLE_DEFAULT_META: WarehouseAIMeta = {
    platform: null,
    provider_label: 'Flexible (Local Ollama & BYOK)',
    title: 'AI Assistant (Local Ollama & BYOK)',
    subtitle: 'Run locally with Ollama for zero data movement, or bring any model key with automatic PII masking',
    badge: 'Flexible Mode',
    engine: 'local_or_byok',
    default_model: 'llama3.2',
    placeholder: 'e.g. llama3.2, gpt-4o-mini',
    hint: 'Local DuckDB supports Ollama and any BYOK cloud provider.',
    requires_explicit_model: false,
}

export function AIAssistantCard({ platform, connected }: AIAssistantCardProps) {
    const queryClient = useQueryClient()
    const { toast } = useToast()

    const normPlatform = (platform || '').trim().toLowerCase() || null
    const platformKey = connected ? (normPlatform ?? 'none') : 'disconnected'

    const [aiProvider, setAiProvider] = useState('disabled')
    const [aiModel, setAiModel] = useState('')
    const [aiBaseUrl, setAiBaseUrl] = useState('')
    const [aiApiKey, setAiApiKey] = useState('')
    const [aiMaskPii, setAiMaskPii] = useState<boolean>(true)
    const [aiStatusMsg, setAiStatusMsg] = useState<string | null>(null)
    const [aiTesting, setAiTesting] = useState(false)
    const [ollamaModels, setOllamaModels] = useState<string[]>([])
    const [useCustomWarehouseModel, setUseCustomWarehouseModel] = useState(false)

    const { data: aiConfig } = useQuery({
        queryKey: ['aiConfig', platformKey],
        queryFn: () => api.getAiConfig(),
    })

    const isCloudWarehouse = Boolean(
        aiConfig?.warehouse_locked ?? (connected && normPlatform && CLOUD_PLATFORMS.has(normPlatform))
    )

    const {
        data: warehouseModelsData,
        isFetching: warehouseModelsLoading,
        refetch: refetchWarehouseModels,
    } = useQuery({
        queryKey: ['warehouseModels', platformKey],
        queryFn: () => api.getWarehouseModels(),
        enabled: isCloudWarehouse,
        staleTime: 60000,
    })

    const warehouseMeta: WarehouseAIMeta =
        aiConfig?.warehouse_meta ||
        (normPlatform && FALLBACK_META[normPlatform]) ||
        FLEXIBLE_DEFAULT_META

    const warehouseModels = warehouseModelsData?.models || []

    useEffect(() => {
        if (!aiConfig) return
        if (aiConfig.enabled) {
            setAiProvider(aiConfig.provider || (isCloudWarehouse ? 'warehouse' : 'ollama'))
            setAiModel(aiConfig.model || '')
            setAiBaseUrl(aiConfig.base_url || '')
            setAiMaskPii(Boolean(aiConfig.mask_pii))
        } else {
            setAiProvider('disabled')
            setAiModel('')
            setAiBaseUrl('')
            setAiMaskPii(!isCloudWarehouse)
        }
        setUseCustomWarehouseModel(false)
        setAiStatusMsg(null)
    }, [aiConfig, isCloudWarehouse])

    useEffect(() => {
        if (isCloudWarehouse || aiProvider !== 'ollama') return
        let cancelled = false
        api.getOllamaModels(aiBaseUrl || 'http://localhost:11434/v1')
            .then((res) => {
                if (cancelled) return
                const models = res.models || []
                setOllamaModels(models)
                if (models.length > 0) {
                    setAiModel((prev) => {
                        if (models.includes(prev)) return prev
                        const match = models.find((m) => m.startsWith(prev))
                        return match || models[0]
                    })
                }
            })
            .catch(() => {})
        return () => {
            cancelled = true
        }
    }, [isCloudWarehouse, aiProvider, aiBaseUrl])

    useEffect(() => {
        if (!isCloudWarehouse || aiProvider !== 'warehouse' || warehouseModels.length === 0) return
        if (aiModel && !warehouseModels.includes(aiModel)) {
            setUseCustomWarehouseModel(true)
        }
    }, [isCloudWarehouse, aiProvider, aiModel, warehouseModels])

    const providerOptions = isCloudWarehouse
        ? [
              { value: 'warehouse', label: warehouseMeta.provider_label },
              { value: 'disabled', label: 'Disabled' },
          ]
        : [
              { value: 'ollama', label: 'Ollama (Local / MacBook)' },
              { value: 'openai', label: 'OpenAI' },
              { value: 'anthropic', label: 'Anthropic Claude' },
              { value: 'gemini', label: 'Google Gemini' },
              { value: 'openai_compatible', label: 'Custom OpenAI-Compatible' },
              { value: 'disabled', label: 'Disabled' },
          ]

    const handleProviderChange = (val: string) => {
        setAiProvider(val)
        setUseCustomWarehouseModel(false)
        if (val === 'warehouse') {
            setAiBaseUrl('')
            setAiApiKey('')
            const defaultModel = warehouseModelsData?.default_model || warehouseMeta.default_model || ''
            setAiModel(defaultModel)
            setAiMaskPii(false)
        } else if (val === 'ollama') {
            setAiBaseUrl('http://localhost:11434/v1')
            setAiModel('llama3.2')
            setAiMaskPii(false)
        } else if (val === 'openai') {
            setAiBaseUrl('https://api.openai.com/v1')
            setAiModel('gpt-4o-mini')
            setAiMaskPii(true)
        } else if (val === 'anthropic') {
            setAiBaseUrl('https://api.anthropic.com/v1')
            setAiModel('claude-3-5-sonnet-latest')
            setAiMaskPii(true)
        } else if (val === 'gemini') {
            setAiBaseUrl('https://generativelanguage.googleapis.com/v1beta')
            setAiModel('gemini-2.0-flash')
            setAiMaskPii(true)
        } else if (val === 'openai_compatible') {
            setAiBaseUrl('')
            setAiMaskPii(true)
        }
    }

    const badgeClass =
        aiProvider === 'ollama' || aiProvider === 'warehouse'
            ? 'badge-success'
            : aiProvider === 'disabled'
            ? 'badge-neutral'
            : 'badge-warning'

    const badgeText =
        aiProvider === 'warehouse'
            ? aiMaskPii
                ? `${warehouseMeta.badge} + PII Masked`
                : warehouseMeta.badge
            : aiProvider === 'ollama'
            ? aiMaskPii
                ? 'Local + PII Masked'
                : 'Local Mode (Zero Egress)'
            : aiProvider === 'disabled'
            ? 'Disabled'
            : 'Cloud + Auto PII Masking'

    const showWarehouseDropdown =
        isCloudWarehouse && aiProvider === 'warehouse' && warehouseModels.length > 0 && !useCustomWarehouseModel

    return (
        <section className="surface-panel">
            <div className="px-4 py-3 bg-subtle border-b border-line rounded-t-md flex flex-wrap items-center justify-between gap-2">
                <div>
                    <h2 className="text-[13px] font-semibold text-ink flex items-center gap-1.5">
                        <Bot className="w-4 h-4 text-accent" />
                        {warehouseMeta.title}
                    </h2>
                    <p className="text-xs text-ink-muted">{warehouseMeta.subtitle}</p>
                </div>
                <span className={badgeClass}>
                    <Shield className="w-3 h-3" />
                    {badgeText}
                </span>
            </div>

            <div className="p-4 space-y-4 text-xs">
                <div className="grid grid-cols-1 sm:grid-cols-2 gap-3.5">
                    <div className="space-y-1">
                        <label className="text-ink-secondary font-medium block">AI Provider</label>
                        <CustomSelect
                            value={aiProvider}
                            onChange={handleProviderChange}
                            options={providerOptions}
                            className="w-full"
                            buttonClassName="py-1.5"
                            menuClassName="left-0 right-auto w-full"
                        />
                    </div>

                    <div className="space-y-1">
                        <div className="flex items-center justify-between gap-2">
                            <label htmlFor="ai-model-input" className="text-ink-secondary font-medium">
                                Model
                            </label>
                            {isCloudWarehouse && aiProvider === 'warehouse' && (
                                <div className="flex items-center gap-2">
                                    {warehouseModels.length > 0 && useCustomWarehouseModel && (
                                        <button
                                            type="button"
                                            onClick={() => setUseCustomWarehouseModel(false)}
                                            className="text-[11px] font-medium text-accent hover:underline"
                                        >
                                            Choose from list
                                        </button>
                                    )}
                                    <button
                                        type="button"
                                        disabled={warehouseModelsLoading}
                                        onClick={async () => {
                                            const res = await refetchWarehouseModels()
                                            const models = res.data?.models || []
                                            if (models.length > 0 && !aiModel) {
                                                setAiModel(res.data?.default_model || models[0])
                                            }
                                            setAiStatusMsg(res.data?.note || `Found ${models.length} model(s).`)
                                        }}
                                        className="text-[11px] font-medium text-accent hover:underline"
                                    >
                                        {warehouseModelsLoading ? 'Refreshing…' : 'Refresh Models'}
                                    </button>
                                </div>
                            )}
                            {!isCloudWarehouse && aiProvider === 'ollama' && (
                                <button
                                    type="button"
                                    onClick={async () => {
                                        try {
                                            const res = await api.getOllamaModels(aiBaseUrl)
                                            setOllamaModels(res.models || [])
                                            if (res.models?.length) {
                                                setAiModel(res.models[0])
                                                setAiStatusMsg(`Found ${res.models.length} local Ollama model(s).`)
                                            } else {
                                                setAiStatusMsg('No Ollama models found. Run `ollama pull llama3.2`.')
                                            }
                                        } catch (err: any) {
                                            setAiStatusMsg(`Ollama lookup failed: ${err.message}`)
                                        }
                                    }}
                                    className="text-[11px] font-medium text-accent hover:underline"
                                >
                                    Refresh Local Models
                                </button>
                            )}
                        </div>

                        {showWarehouseDropdown ? (
                            <CustomSelect
                                value={warehouseModels.includes(aiModel) ? aiModel : ''}
                                onChange={(val) => {
                                    if (val === '__custom__') {
                                        setUseCustomWarehouseModel(true)
                                    } else {
                                        setAiModel(val)
                                    }
                                }}
                                options={[
                                    ...warehouseModels.map((m) => ({ value: m, label: m })),
                                    { value: '__custom__', label: 'Custom model / endpoint…' },
                                ]}
                                placeholder={warehouseMeta.placeholder || 'Select a model…'}
                                className="w-full"
                                buttonClassName="py-1.5 font-mono"
                                menuClassName="left-0 w-full font-mono"
                            />
                        ) : !isCloudWarehouse && aiProvider === 'ollama' && ollamaModels.length > 0 ? (
                            <CustomSelect
                                value={aiModel}
                                onChange={setAiModel}
                                options={ollamaModels.map((m) => ({ value: m, label: m }))}
                                className="w-full"
                                buttonClassName="py-1.5"
                            />
                        ) : (
                            <input
                                id="ai-model-input"
                                type="text"
                                value={aiModel}
                                onChange={(e) => setAiModel(e.target.value)}
                                placeholder={warehouseMeta.placeholder}
                                disabled={aiProvider === 'disabled'}
                                className="input-field font-mono text-xs"
                            />
                        )}
                    </div>

                    {!isCloudWarehouse && (
                        <div className="space-y-1">
                            <label htmlFor="ai-base-url-input" className="text-ink-secondary font-medium block">
                                Base URL
                            </label>
                            <input
                                id="ai-base-url-input"
                                type="text"
                                value={aiBaseUrl}
                                onChange={(e) => setAiBaseUrl(e.target.value)}
                                placeholder="http://localhost:11434/v1"
                                disabled={aiProvider === 'disabled'}
                                className="input-field font-mono text-xs"
                            />
                        </div>
                    )}

                    {!isCloudWarehouse && aiProvider !== 'ollama' && aiProvider !== 'disabled' && (
                        <div className="space-y-1">
                            <div className="flex items-center justify-between">
                                <label htmlFor="ai-api-key-input" className="text-ink-secondary font-medium block">
                                    API Key
                                </label>
                                {aiConfig?.has_api_key && aiConfig.provider === aiProvider && (
                                    <span className="text-[11px] font-medium text-status-success">
                                        Key configured
                                    </span>
                                )}
                            </div>
                            <input
                                id="ai-api-key-input"
                                type="password"
                                autoComplete="off"
                                value={aiApiKey}
                                onChange={(e) => setAiApiKey(e.target.value)}
                                placeholder={
                                    aiConfig?.has_api_key && aiConfig.provider === aiProvider
                                        ? 'Configured (leave blank to keep existing key)'
                                        : 'sk-... (stored in memory only)'
                                }
                                className="input-field font-mono text-xs"
                            />
                        </div>
                    )}
                </div>

                {isCloudWarehouse && (
                    <div className="flex flex-wrap items-center gap-2 text-[11px] text-ink-muted">
                        {warehouseModelsData?.source && warehouseModelsData.source !== 'none' && (
                            <span className="badge-neutral">
                                {warehouseModelsData.source === 'live' ? 'Live from workspace' : 'Suggested models'}
                            </span>
                        )}
                        <span>{warehouseModelsData?.note || warehouseMeta.hint}</span>
                    </div>
                )}

                <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-3 pt-2 border-t border-line">
                    <label className="inline-flex items-center gap-2 text-xs text-ink-secondary cursor-pointer">
                        <input
                            type="checkbox"
                            checked={
                                aiProvider !== 'ollama' && aiProvider !== 'warehouse' && aiProvider !== 'disabled'
                                    ? true
                                    : aiMaskPii
                            }
                            onChange={(e) => setAiMaskPii(e.target.checked)}
                            disabled={aiProvider !== 'ollama' && aiProvider !== 'warehouse'}
                            className="rounded border-line-strong text-accent focus:ring-accent"
                        />
                        <span>
                            Mask PII before sending to AI
                            {aiProvider !== 'ollama' && aiProvider !== 'warehouse' && aiProvider !== 'disabled' && (
                                <span className="text-status-warning ml-1">
                                    (enforced for non-local models)
                                </span>
                            )}
                        </span>
                    </label>

                    <div className="flex items-center gap-2">
                        {aiConfig?.enabled && (
                            <button
                                type="button"
                                disabled={aiTesting}
                                onClick={async () => {
                                    setAiTesting(true)
                                    setAiStatusMsg(null)
                                    try {
                                        const res = await api.testAiConnection()
                                        const msg = `Connected to ${res.provider} (${res.model}) in ${res.latency_ms}ms — PII masking: ${
                                            res.mask_pii ? 'ON' : 'OFF (local)'
                                        }`
                                        setAiStatusMsg(msg)
                                        toast('success', 'AI Assistant ready', msg)
                                    } catch (err: any) {
                                        const errMsg = `AI test failed: ${err.message || String(err)}`
                                        setAiStatusMsg(errMsg)
                                        toast('error', 'AI test failed', err.message || String(err))
                                    } finally {
                                        setAiTesting(false)
                                    }
                                }}
                                className="btn-secondary text-xs"
                            >
                                Test Current
                            </button>
                        )}
                        <button
                            type="button"
                            disabled={aiTesting}
                            onClick={async () => {
                                setAiTesting(true)
                                setAiStatusMsg(null)
                                try {
                                    await api.updateAiConfig({
                                        provider: aiProvider,
                                        model: aiModel.trim(),
                                        base_url: isCloudWarehouse ? undefined : aiBaseUrl.trim(),
                                        api_key: isCloudWarehouse ? undefined : aiApiKey.trim() || undefined,
                                        mask_pii:
                                            aiProvider === 'ollama' || aiProvider === 'warehouse' ? aiMaskPii : true,
                                    })
                                    await queryClient.invalidateQueries({ queryKey: ['aiConfig'] })
                                    if (aiProvider === 'disabled') {
                                        setAiStatusMsg('AI Assistant disabled.')
                                        toast('info', 'AI Assistant disabled')
                                    } else {
                                        const res = await api.testAiConnection()
                                        const msg = `Connected to ${res.provider} (${res.model}) in ${res.latency_ms}ms — PII masking: ${
                                            res.mask_pii ? 'ON' : 'OFF (local)'
                                        }`
                                        setAiStatusMsg(msg)
                                        toast('success', 'AI Assistant ready', msg)
                                    }
                                } catch (err: any) {
                                    const errMsg = `AI test failed: ${err.message || String(err)}`
                                    setAiStatusMsg(errMsg)
                                    toast('error', 'AI test failed', err.message || String(err))
                                } finally {
                                    setAiTesting(false)
                                }
                            }}
                            className="btn-primary text-xs"
                        >
                            {aiTesting ? (
                                <Loader2 className="w-3.5 h-3.5 animate-spin" />
                            ) : (
                                <Bot className="w-3.5 h-3.5" />
                            )}
                            <span>Save &amp; Test AI</span>
                        </button>
                    </div>
                </div>

                {aiStatusMsg && (
                    <div className="p-2.5 rounded-md bg-subtle border border-line text-xs font-mono text-ink-secondary">
                        {aiStatusMsg}
                    </div>
                )}
            </div>
        </section>
    )
}
