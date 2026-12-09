import { useMemo, useState } from 'react'
import { EyeOff, Search, ShieldCheck } from 'lucide-react'
import type { AttributeSpec, SemanticCatalog } from '../../api/semanticClient'

interface CatalogTabProps {
    catalog: SemanticCatalog
    extraPiiInput: string
    onExtraPiiChange: (val: string) => void
    onApplyExtraPii: () => void
}

function formatSummaryStats(attr: AttributeSpec): string {
    if (attr.is_pii_protected) {
        return 'Raw values suppressed (Zero-PII)'
    }
    if (attr.semantic_role === 'measure' && (attr.min_value !== null || attr.max_value !== null)) {
        const parts: string[] = []
        if (attr.min_value !== null && attr.min_value !== undefined) parts.push(`min ${attr.min_value}`)
        if (attr.avg_value !== null && attr.avg_value !== undefined) parts.push(`avg ${attr.avg_value}`)
        if (attr.max_value !== null && attr.max_value !== undefined) parts.push(`max ${attr.max_value}`)
        return parts.join(' · ')
    }
    if (attr.semantic_role === 'timestamp' && (attr.min_value || attr.max_value)) {
        return `${String(attr.min_value || '').slice(0, 10)} → ${String(attr.max_value || '').slice(0, 10)}`
    }
    if (attr.distinct_count !== null && attr.distinct_count !== undefined) {
        return `${attr.distinct_count} distinct`
    }
    return '—'
}

export default function CatalogTab({
    catalog,
    extraPiiInput,
    onExtraPiiChange,
    onApplyExtraPii,
}: CatalogTabProps) {
    const [search, setSearch] = useState('')
    const [roleFilter, setRoleFilter] = useState<string>('all')
    const [hidePii, setHidePii] = useState(false)

    const filteredAttrs = useMemo(() => {
        const q = search.trim().toLowerCase()
        return catalog.attributes.filter((attr) => {
            if (hidePii && attr.is_pii_protected) return false
            if (roleFilter !== 'all' && attr.semantic_role !== roleFilter) return false
            if (!q) return true
            return (
                attr.name.toLowerCase().includes(q) ||
                attr.description.toLowerCase().includes(q) ||
                (attr.survivorship_strategy || '').toLowerCase().includes(q)
            )
        })
    }, [catalog.attributes, hidePii, roleFilter, search])

    return (
        <div className="space-y-4">
            {/* Entity Kinds & Source Lineage */}
            <div className="surface-panel p-4 space-y-3">
                <div className="flex flex-wrap items-center justify-between gap-2">
                    <div>
                        <h3 className="text-sm font-semibold text-ink">Resolved Entity Kinds & Lineage</h3>
                        <p className="text-xs text-ink-muted">
                            Derived dynamically from <code className="font-mono">source_table.entity_kind</code> and active survivorship rules.
                        </p>
                    </div>
                    <span className="badge-neutral font-mono text-[11px]">
                        PK: {catalog.primary_key}
                    </span>
                </div>

                {catalog.entity_kinds.length > 0 ? (
                    <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-2.5">
                        {catalog.entity_kinds.map((ek) => (
                            <div
                                key={ek.entity_kind}
                                className="surface-subtle px-3 py-2.5 flex items-center justify-between gap-2"
                            >
                                <div className="min-w-0">
                                    <div className="flex items-center gap-2">
                                        <span className="font-mono text-xs font-semibold text-ink uppercase">
                                            {ek.entity_kind}
                                        </span>
                                        <span className="badge-accent tabular-nums">
                                            {(ek.share * 100).toFixed(0)}%
                                        </span>
                                    </div>
                                    <div className="text-[11px] text-ink-muted truncate mt-0.5">
                                        Sources: {ek.source_tables.length ? ek.source_tables.join(', ') : '—'}
                                    </div>
                                </div>
                                <div className="text-right shrink-0">
                                    <div className="text-sm font-semibold text-ink tabular-nums">
                                        {ek.profile_count.toLocaleString()}
                                    </div>
                                    <div className="text-[10px] text-ink-subtle">profiles</div>
                                </div>
                            </div>
                        ))}
                    </div>
                ) : (
                    <p className="text-xs text-ink-muted">No entity kinds detected on source tables.</p>
                )}
            </div>

            {/* Filter & Redaction Controls */}
            <div className="surface-panel p-3.5 flex flex-wrap items-center justify-between gap-3">
                <div className="flex flex-wrap items-center gap-2 flex-1 min-w-[240px]">
                    <div className="relative flex-1 max-w-xs">
                        <Search className="w-3.5 h-3.5 text-ink-subtle absolute left-2.5 top-1/2 -translate-y-1/2" />
                        <input
                            type="text"
                            value={search}
                            onChange={(e) => setSearch(e.target.value)}
                            placeholder="Filter attributes..."
                            className="input-field pl-8"
                        />
                    </div>
                    <select
                        value={roleFilter}
                        onChange={(e) => setRoleFilter(e.target.value)}
                        aria-label="Filter by semantic role"
                        className="input-field w-auto"
                    >
                        <option value="all">All roles</option>
                        <option value="dimension">Dimensions</option>
                        <option value="measure">Measures</option>
                        <option value="timestamp">Timestamps</option>
                        <option value="boolean">Booleans</option>
                        <option value="pii_protected">PII-protected</option>
                    </select>
                    <button
                        type="button"
                        onClick={() => setHidePii((v) => !v)}
                        className={hidePii ? 'btn-primary text-xs' : 'btn-secondary text-xs'}
                    >
                        <EyeOff className="w-3.5 h-3.5" />
                        {hidePii ? 'Showing Safe Only' : 'Hide PII Columns'}
                    </button>
                </div>

                <div className="flex items-center gap-2">
                    <input
                        type="text"
                        value={extraPiiInput}
                        onChange={(e) => onExtraPiiChange(e.target.value)}
                        placeholder="Extra PII cols (comma-sep)"
                        className="input-field w-48 text-xs"
                    />
                    <button type="button" onClick={onApplyExtraPii} className="btn-secondary text-xs">
                        Redact
                    </button>
                </div>
            </div>

            {/* Attribute Catalog Table */}
            <div className="surface-panel overflow-x-auto">
                <table className="w-full border-collapse">
                    <thead>
                        <tr>
                            <th className="table-th">Attribute</th>
                            <th className="table-th">Role / Protection</th>
                            <th className="table-th">Survivorship</th>
                            <th className="table-th">Fill Rate</th>
                            <th className="table-th">Conflict Rate</th>
                            <th className="table-th">Safe Aggregates / Top Values</th>
                        </tr>
                    </thead>
                    <tbody>
                        {filteredAttrs.map((attr) => (
                            <tr key={attr.name} className="hover:bg-subtle/60 transition-colors">
                                <td className="table-td align-top">
                                    <div className="font-mono text-xs font-semibold text-ink">{attr.name}</div>
                                    <div className="text-[11px] font-mono text-ink-subtle">{attr.sql_type}</div>
                                </td>
                                <td className="table-td align-top whitespace-nowrap">
                                    {attr.is_pii_protected ? (
                                        <span className="badge-warning">
                                            <ShieldCheck className="w-3 h-3" />
                                            PII-PROTECTED ({attr.pii_reason || 'policy'})
                                        </span>
                                    ) : (
                                        <span className="badge-neutral uppercase">{attr.semantic_role}</span>
                                    )}
                                </td>
                                <td className="table-td align-top">
                                    {attr.survivorship_strategy ? (
                                        <div>
                                            <span className="font-mono text-xs text-ink">
                                                {attr.survivorship_strategy}
                                            </span>
                                            {attr.source_priority.length > 0 && (
                                                <div className="text-[11px] text-ink-muted">
                                                    {attr.source_priority.join(' > ')}
                                                </div>
                                            )}
                                        </div>
                                    ) : (
                                        <span className="text-xs text-ink-subtle">—</span>
                                    )}
                                </td>
                                <td className="table-td align-top tabular-nums whitespace-nowrap">
                                    {attr.fill_rate !== null && attr.fill_rate !== undefined ? (
                                        <div className="flex items-center gap-2">
                                            <div className="w-16 h-1.5 rounded-full bg-subtle overflow-hidden border border-line">
                                                <div
                                                    className="h-full bg-accent"
                                                    style={{ width: `${Math.min(100, Math.round(attr.fill_rate * 100))}%` }}
                                                />
                                            </div>
                                            <span className="text-xs text-ink">
                                                {(attr.fill_rate * 100).toFixed(0)}%
                                            </span>
                                        </div>
                                    ) : (
                                        <span className="text-xs text-ink-subtle">—</span>
                                    )}
                                </td>
                                <td className="table-td align-top tabular-nums whitespace-nowrap">
                                    {attr.conflict_rate !== null && attr.conflict_rate !== undefined ? (
                                        <span
                                            className={
                                                attr.conflict_rate > 0 ? 'badge-warning' : 'badge-success'
                                            }
                                        >
                                            {(attr.conflict_rate * 100).toFixed(1)}%
                                        </span>
                                    ) : (
                                        <span className="text-xs text-ink-subtle">—</span>
                                    )}
                                </td>
                                <td className="table-td align-top">
                                    <div className="text-xs text-ink-secondary">{formatSummaryStats(attr)}</div>
                                    {!attr.is_pii_protected && attr.top_values.length > 0 && (
                                        <div className="flex flex-wrap gap-1 mt-1">
                                            {attr.top_values.slice(0, 6).map((tv) => (
                                                <span
                                                    key={tv.value}
                                                    className="px-1.5 py-0.5 rounded bg-subtle border border-line text-[11px] font-mono text-ink-secondary"
                                                >
                                                    {tv.value} ({tv.count})
                                                </span>
                                            ))}
                                        </div>
                                    )}
                                </td>
                            </tr>
                        ))}
                        {filteredAttrs.length === 0 && (
                            <tr>
                                <td colSpan={6} className="table-td text-center py-6 text-ink-muted">
                                    No attributes match the active filter.
                                </td>
                            </tr>
                        )}
                    </tbody>
                </table>
            </div>
        </div>
    )
}
