import { useState } from 'react'
import { useMutation, useQuery } from '@tanstack/react-query'
import { Check, Copy, Download, FileCode2, MessageSquare } from 'lucide-react'
import { semanticApi, type SemanticPublishResponse } from '../../api/semanticClient'
import { useToast } from '../../components/Toast'

interface ExportPublishTabProps {
    lensId: string
    excludePii: string
}

type ExportFormat = 'snowflake' | 'databricks' | 'dbt' | 'manifest'

const FORMAT_OPTIONS: Array<{ id: ExportFormat; label: string; ext: string; note: string }> = [
    {
        id: 'snowflake',
        label: 'Snowflake Semantic View',
        ext: 'yaml',
        note: 'Cortex Analyst YAML with joins to quality & cluster confidence.',
    },
    {
        id: 'databricks',
        label: 'Databricks Metric View',
        ext: 'yaml',
        note: 'Unity Catalog Metric View v0.1 YAML.',
    },
    {
        id: 'dbt',
        label: 'dbt + MetricFlow',
        ext: 'yml',
        note: 'Portable schema.yml tests + semantic_models.yml metrics.',
    },
    {
        id: 'manifest',
        label: 'JSON Manifest',
        ext: 'json',
        note: 'Canonical portable JSON specification across all warehouses.',
    },
]

export default function ExportPublishTab({ lensId, excludePii }: ExportPublishTabProps) {
    const { toast } = useToast()
    const [format, setFormat] = useState<ExportFormat>('snowflake')
    const [database, setDatabase] = useState('')
    const [catalogName, setCatalogName] = useState('')
    const [schema, setSchema] = useState('idr_out')
    const [dbtFileTab, setDbtFileTab] = useState<'schema.yml' | 'semantic_models.yml'>('schema.yml')
    const [copied, setCopied] = useState(false)
    const [publishResult, setPublishResult] = useState<SemanticPublishResponse | null>(null)

    const { data, isFetching, error } = useQuery({
        queryKey: ['semanticExport', format, lensId, database, catalogName, schema, excludePii],
        queryFn: () =>
            semanticApi.exportSpec({
                format,
                lens_id: lensId,
                database: database.trim() || undefined,
                catalog_name: catalogName.trim() || undefined,
                schema: schema.trim() || 'idr_out',
                exclude_pii: excludePii || undefined,
            }),
    })

    const publishMut = useMutation({
        mutationFn: (applyComments: boolean) =>
            semanticApi.publishComments({
                lens_id: lensId,
                apply_comments: applyComments,
                exclude_pii: excludePii ? excludePii.split(',').map((s) => s.trim()).filter(Boolean) : [],
            }),
        onSuccess: (res) => {
            setPublishResult(res)
            if (res.status === 'dry_run') {
                toast('info', `Generated ${res.statements_total} comment DDL statements`)
            } else {
                toast('success', `Applied ${res.applied_count ?? 0}/${res.statements_total} warehouse comments`)
            }
        },
        onError: (err: Error) => {
            toast('error', 'Comment publish failed', err.message)
        },
    })

    const renderedCode = (() => {
        if (!data) return ''
        if (format === 'manifest') return JSON.stringify(data.manifest || {}, null, 2)
        if (format === 'dbt') return (data.files && data.files[dbtFileTab]) || ''
        return data.yaml || ''
    })()

    const handleCopy = async () => {
        if (!renderedCode) return
        await navigator.clipboard.writeText(renderedCode)
        setCopied(true)
        setTimeout(() => setCopied(false), 1800)
        toast('info', 'Copied semantic spec to clipboard')
    }

    const handleDownload = () => {
        if (!renderedCode) return
        const filename =
            format === 'dbt'
                ? dbtFileTab
                : format === 'manifest'
                ? 'idr_semantic_manifest.json'
                : `idr_semantic_${format}.yaml`
        const blob = new Blob([renderedCode], { type: 'text/plain;charset=utf-8' })
        const url = URL.createObjectURL(blob)
        const a = document.createElement('a')
        a.href = url
        a.download = filename
        a.click()
        URL.revokeObjectURL(url)
    }

    return (
        <div className="space-y-4">
            {/* Target Platform Selector */}
            <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-2.5">
                {FORMAT_OPTIONS.map((opt) => {
                    const active = format === opt.id
                    return (
                        <button
                            key={opt.id}
                            type="button"
                            onClick={() => setFormat(opt.id)}
                            className={`text-left p-3 rounded-md border transition-colors ${
                                active
                                    ? 'bg-accent-soft border-accent-border text-ink'
                                    : 'bg-surface border-line hover:bg-subtle text-ink-secondary'
                            }`}
                        >
                            <div className="flex items-center justify-between gap-2">
                                <span className="text-xs font-semibold text-ink">{opt.label}</span>
                                <span className="badge-neutral font-mono uppercase">{opt.ext}</span>
                            </div>
                            <p className="text-[11px] text-ink-muted mt-1 leading-snug">{opt.note}</p>
                        </button>
                    )
                })}
            </div>

            {/* Spec Preview & Download */}
            <div className="surface-panel p-4 space-y-3">
                <div className="flex flex-wrap items-center justify-between gap-3">
                    <div className="flex flex-wrap items-center gap-2">
                        <FileCode2 className="w-4 h-4 text-accent" />
                        <h3 className="text-sm font-semibold text-ink">Generated Semantic Spec</h3>
                        {format === 'snowflake' && (
                            <input
                                type="text"
                                value={database}
                                onChange={(e) => setDatabase(e.target.value)}
                                placeholder="Snowflake DB (optional)"
                                className="input-field w-44 text-xs"
                            />
                        )}
                        {format === 'databricks' && (
                            <input
                                type="text"
                                value={catalogName}
                                onChange={(e) => setCatalogName(e.target.value)}
                                placeholder="UC Catalog (optional)"
                                className="input-field w-44 text-xs"
                            />
                        )}
                        {(format === 'snowflake' || format === 'databricks') && (
                            <input
                                type="text"
                                value={schema}
                                onChange={(e) => setSchema(e.target.value)}
                                placeholder="Schema (idr_out)"
                                className="input-field w-32 text-xs"
                            />
                        )}
                        {format === 'dbt' && (
                            <div className="inline-flex rounded-md border border-line bg-subtle p-0.5">
                                {(['schema.yml', 'semantic_models.yml'] as const).map((tab) => (
                                    <button
                                        key={tab}
                                        type="button"
                                        onClick={() => setDbtFileTab(tab)}
                                        className={`px-2.5 py-1 rounded text-xs font-mono ${
                                            dbtFileTab === tab
                                                ? 'bg-surface text-ink font-semibold'
                                                : 'text-ink-muted hover:text-ink'
                                        }`}
                                    >
                                        {tab}
                                    </button>
                                ))}
                            </div>
                        )}
                    </div>

                    <div className="flex items-center gap-2">
                        <button
                            type="button"
                            onClick={handleCopy}
                            disabled={!renderedCode}
                            className="btn-secondary text-xs"
                        >
                            {copied ? <Check className="w-3.5 h-3.5 text-status-success" /> : <Copy className="w-3.5 h-3.5" />}
                            Copy
                        </button>
                        <button
                            type="button"
                            onClick={handleDownload}
                            disabled={!renderedCode}
                            className="btn-primary text-xs"
                        >
                            <Download className="w-3.5 h-3.5" />
                            Download
                        </button>
                    </div>
                </div>

                {error && (
                    <div className="p-3 rounded-md bg-status-danger-soft border border-status-danger-border text-xs text-status-danger">
                        {(error as Error).message}
                    </div>
                )}

                <pre className="p-3 rounded-md bg-canvas border border-line text-xs font-mono text-ink-secondary overflow-x-auto max-h-[380px]">
                    {isFetching && !renderedCode ? 'Generating semantic specification...' : renderedCode}
                </pre>
            </div>

            {/* Warehouse Table/Column Comments Publisher */}
            <div className="surface-panel p-4 space-y-3">
                <div className="flex flex-wrap items-center justify-between gap-3">
                    <div>
                        <div className="flex items-center gap-2">
                            <MessageSquare className="w-4 h-4 text-accent" />
                            <h3 className="text-sm font-semibold text-ink">Warehouse Catalog Comments</h3>
                        </div>
                        <p className="text-xs text-ink-muted mt-0.5">
                            Generate or push table/column descriptions directly into warehouse metadata (<code className="font-mono">COMMENT ON</code> / <code className="font-mono">SET OPTIONS</code>).
                        </p>
                    </div>
                    <div className="flex items-center gap-2">
                        <button
                            type="button"
                            onClick={() => publishMut.mutate(false)}
                            disabled={publishMut.isPending}
                            className="btn-secondary text-xs"
                        >
                            Preview Comment DDL
                        </button>
                        <button
                            type="button"
                            onClick={() => publishMut.mutate(true)}
                            disabled={publishMut.isPending}
                            className="btn-primary text-xs"
                        >
                            Apply Comments to Warehouse
                        </button>
                    </div>
                </div>

                {publishResult && (
                    <div className="space-y-2">
                        <div className="flex flex-wrap items-center gap-2 text-xs">
                            <span
                                className={
                                    publishResult.status === 'ok' ? 'badge-success' : 'badge-accent'
                                }
                            >
                                {publishResult.status.toUpperCase()}
                            </span>
                            <span className="text-ink-secondary">
                                Target: <code className="font-mono">{publishResult.target_table}</code> ·{' '}
                                {publishResult.statements_total} statements
                                {publishResult.applied_count !== undefined
                                    ? ` (${publishResult.applied_count} applied)`
                                    : ''}
                            </span>
                        </div>
                        {publishResult.statements && publishResult.statements.length > 0 && (
                            <pre className="p-3 rounded-md bg-canvas border border-line text-xs font-mono text-ink-secondary overflow-x-auto max-h-48">
                                {publishResult.statements.map((s) => `${s};`).join('\n')}
                            </pre>
                        )}
                        {publishResult.warnings && publishResult.warnings.length > 0 && (
                            <div className="p-2.5 rounded-md bg-status-warning-soft border border-status-warning-border text-xs text-status-warning">
                                {publishResult.warnings.join(' | ')}
                            </div>
                        )}
                    </div>
                )}
            </div>
        </div>
    )
}
