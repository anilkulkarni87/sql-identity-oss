import { useState } from 'react'
import { Link } from 'react-router-dom'
import { useQuery } from '@tanstack/react-query'
import { RefreshCw, ShieldCheck } from 'lucide-react'
import { semanticApi } from '../../api/semanticClient'
import CatalogTab from './CatalogTab'
import ExportPublishTab from './ExportPublishTab'
import SegmentsTab from './SegmentsTab'

type TabKey = 'catalog' | 'export' | 'segments'

export default function SemanticPage() {
    const [tab, setTab] = useState<TabKey>('catalog')
    const [lensId, setLensId] = useState('default')
    const [extraPiiInput, setExtraPiiInput] = useState('')
    const [appliedExtraPii, setAppliedExtraPii] = useState('')

    const { data: catalog, isLoading, isFetching, error, refetch } = useQuery({
        queryKey: ['semanticCatalog', lensId, appliedExtraPii],
        queryFn: () =>
            semanticApi.getCatalog({
                lens_id: lensId,
                exclude_pii: appliedExtraPii || undefined,
            }),
        retry: false,
    })

    const lensOptions = ['default', ...(catalog?.lenses.filter((l) => l.has_materialized_profiles).map((l) => l.lens_id) || [])]

    return (
        <div className="space-y-4">
            {/* Header */}
            <div className="flex flex-wrap items-center justify-between gap-3">
                <div>
                    <h1 className="text-lg font-semibold text-ink tracking-tight">Semantic & Segments</h1>
                    <p className="text-xs text-ink-muted">
                        Zero-PII Golden Layer context publishing, multi-warehouse specs, and governed entity segments.
                    </p>
                </div>
                <div className="flex items-center gap-2">
                    <select
                        value={lensId}
                        onChange={(e) => setLensId(e.target.value)}
                        aria-label="Select identity lens"
                        className="input-field w-40 text-xs"
                    >
                        {lensOptions.map((opt) => (
                            <option key={opt} value={opt}>
                                lens: {opt}
                            </option>
                        ))}
                    </select>
                    <button
                        type="button"
                        onClick={() => refetch()}
                        disabled={isFetching}
                        className="btn-secondary text-xs"
                    >
                        <RefreshCw className={`w-3.5 h-3.5 ${isFetching ? 'animate-spin' : ''}`} />
                        Refresh
                    </button>
                </div>
            </div>

            {isLoading && (
                <div className="grid grid-cols-2 md:grid-cols-5 gap-3">
                    {[0, 1, 2, 3, 4].map((i) => (
                        <div key={i} className="h-20 rounded-md bg-subtle border border-line animate-pulse" />
                    ))}
                </div>
            )}

            {error && !isLoading && (
                <div className="surface-panel p-6 text-center space-y-2">
                    <div className="text-sm font-semibold text-ink">Golden Layer Semantic Catalog Unavailable</div>
                    <p className="text-xs text-ink-muted max-w-lg mx-auto">
                        {(error as Error).message}. Connect a warehouse and complete an identity resolution run first.
                    </p>
                    <div className="pt-2">
                        <Link to="/setup" className="btn-primary text-xs">
                            Open Identity Studio
                        </Link>
                    </div>
                </div>
            )}

            {catalog && (
                <>
                    {/* KPI Strip */}
                    <div className="grid grid-cols-2 md:grid-cols-5 gap-3">
                        <div className="surface-panel p-3">
                            <div className="text-[11px] font-medium text-ink-muted">Golden Profiles</div>
                            <div className="text-lg font-semibold text-ink tabular-nums mt-0.5">
                                {catalog.quality.total_profiles.toLocaleString()}
                            </div>
                        </div>
                        <div className="surface-panel p-3">
                            <div className="text-[11px] font-medium text-ink-muted">Entity Kinds</div>
                            <div className="text-lg font-semibold text-ink tabular-nums mt-0.5">
                                {catalog.entity_kinds.length || 1}
                            </div>
                        </div>
                        <div className="surface-panel p-3">
                            <div className="text-[11px] font-medium text-ink-muted">Avg Completeness</div>
                            <div className="text-lg font-semibold text-ink tabular-nums mt-0.5">
                                {catalog.quality.avg_completeness !== null &&
                                catalog.quality.avg_completeness !== undefined
                                    ? `${(catalog.quality.avg_completeness * 100).toFixed(0)}%`
                                    : 'N/A'}
                            </div>
                        </div>
                        <div className="surface-panel p-3">
                            <div className="text-[11px] font-medium text-ink-muted">Conflict Profiles</div>
                            <div className="text-lg font-semibold text-ink tabular-nums mt-0.5">
                                {catalog.quality.profiles_with_conflicts.toLocaleString()}
                            </div>
                        </div>
                        <div className="surface-panel p-3">
                            <div className="text-[11px] font-medium text-ink-muted flex items-center gap-1">
                                <ShieldCheck className="w-3.5 h-3.5 text-status-success" />
                                PII Shielded
                            </div>
                            <div className="text-lg font-semibold text-ink tabular-nums mt-0.5">
                                {catalog.pii_excluded_columns.length} cols
                            </div>
                        </div>
                    </div>

                    {/* Tab Strip */}
                    <div className="flex items-center gap-1 border-b border-line">
                        {(
                            [
                                { id: 'catalog', label: 'Semantic Catalog' },
                                { id: 'export', label: 'Export & Publish' },
                                { id: 'segments', label: 'Governed Segments' },
                            ] as Array<{ id: TabKey; label: string }>
                        ).map((t) => (
                            <button
                                key={t.id}
                                type="button"
                                onClick={() => setTab(t.id)}
                                className={`px-3.5 py-2 text-xs font-medium border-b-2 transition-colors ${
                                    tab === t.id
                                        ? 'border-accent text-accent'
                                        : 'border-transparent text-ink-muted hover:text-ink'
                                }`}
                            >
                                {t.label}
                            </button>
                        ))}
                    </div>

                    {tab === 'catalog' && (
                        <CatalogTab
                            catalog={catalog}
                            extraPiiInput={extraPiiInput}
                            onExtraPiiChange={setExtraPiiInput}
                            onApplyExtraPii={() => setAppliedExtraPii(extraPiiInput.trim())}
                        />
                    )}
                    {tab === 'export' && (
                        <ExportPublishTab lensId={catalog.lens_id} excludePii={appliedExtraPii} />
                    )}
                    {tab === 'segments' && (
                        <SegmentsTab catalog={catalog} lensId={catalog.lens_id} />
                    )}
                </>
            )}
        </div>
    )
}
