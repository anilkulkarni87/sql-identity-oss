import { useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Database, Play, Plus, Sparkles, Trash2 } from 'lucide-react'
import {
    semanticApi,
    type SegmentDefinition,
    type SegmentPreviewResult,
    type SegmentSuggestionItem,
    type SemanticCatalog,
} from '../../api/semanticClient'
import { useToast } from '../../components/Toast'

interface SegmentsTabProps {
    catalog: SemanticCatalog
    lensId: string
}

export default function SegmentsTab({ catalog, lensId }: SegmentsTabProps) {
    const { toast } = useToast()
    const queryClient = useQueryClient()

    const [goal, setGoal] = useState('')
    const [suggestions, setSuggestions] = useState<SegmentSuggestionItem[]>([])

    const [segmentId, setSegmentId] = useState('')
    const [name, setName] = useState('')
    const [description, setDescription] = useState('')
    const [entityKind, setEntityKind] = useState('')
    const [filterSql, setFilterSql] = useState('')
    const [minCompleteness, setMinCompleteness] = useState<string>('')
    const [excludeConflicts, setExcludeConflicts] = useState(true)
    const [minConfidence, setMinConfidence] = useState<string>('')
    const [preview, setPreview] = useState<SegmentPreviewResult | null>(null)

    const safeColumns = catalog.attributes
        .filter((a) => !a.is_pii_protected && !['resolved_id', 'run_id', 'updated_at'].includes(a.name))
        .map((a) => a.name)

    const { data: savedData, isFetching: loadingSaved } = useQuery({
        queryKey: ['segments'],
        queryFn: () => semanticApi.listSegments(true),
    })
    const savedSegments = savedData?.segments || []

    const suggestMut = useMutation({
        mutationFn: () =>
            semanticApi.suggestSegments({
                goal: goal.trim(),
                lens_id: lensId,
                max_suggestions: 5,
                save_valid: false,
            }),
        onSuccess: (res) => {
            setSuggestions(res.suggestions)
            toast('success', `Proposed ${res.total_proposed} segments (${res.valid_count} validated)`)
        },
        onError: (err: Error) => toast('error', 'AI segment suggestion failed', err.message),
    })

    const previewMut = useMutation({
        mutationFn: () =>
            semanticApi.previewSegment({
                filter_sql: filterSql.trim() || '1 = 1',
                entity_kind: entityKind || null,
                lens_id: lensId,
                min_completeness: minCompleteness !== '' ? Number(minCompleteness) : null,
                exclude_conflicts: excludeConflicts,
                min_confidence: minConfidence !== '' ? Number(minConfidence) : null,
            }),
        onSuccess: (res) => setPreview(res),
        onError: (err: Error) => toast('error', 'Preview failed', err.message),
    })

    const saveMut = useMutation({
        mutationFn: async (materializeAfter: boolean) => {
            const cleanId = segmentId.trim().toLowerCase()
            await semanticApi.createSegment({
                segment_id: cleanId,
                name: name.trim() || cleanId,
                description: description.trim(),
                entity_kind: entityKind || null,
                lens_id: lensId,
                filter_sql: filterSql.trim(),
                min_completeness: minCompleteness !== '' ? Number(minCompleteness) : null,
                exclude_conflicts: excludeConflicts,
                min_confidence: minConfidence !== '' ? Number(minConfidence) : null,
            })
            if (materializeAfter) {
                return semanticApi.materializeSegment(cleanId)
            }
            return null
        },
        onSuccess: (matRes) => {
            queryClient.invalidateQueries({ queryKey: ['segments'] })
            if (matRes) {
                setPreview(matRes.preview)
                toast('success', `Materialized ${matRes.target_table}`, `${matRes.row_count} rows written`)
            } else {
                toast('success', 'Segment definition saved')
            }
        },
        onError: (err: Error) => toast('error', 'Failed to save segment', err.message),
    })

    const materializeMut = useMutation({
        mutationFn: (id: string) => semanticApi.materializeSegment(id),
        onSuccess: (res) => {
            toast('success', `Materialized ${res.target_table}`, `${res.row_count} rows written`)
        },
        onError: (err: Error) => toast('error', 'Materialization failed', err.message),
    })

    const deleteMut = useMutation({
        mutationFn: (id: string) => semanticApi.deleteSegment(id),
        onSuccess: (res) => {
            queryClient.invalidateQueries({ queryKey: ['segments'] })
            toast('info', `Deleted segment '${res.segment_id}'`)
        },
        onError: (err: Error) => toast('error', 'Delete failed', err.message),
    })

    const loadIntoBuilder = (item: Pick<
        SegmentDefinition,
        'segment_id' | 'name' | 'description' | 'entity_kind' | 'filter_sql' | 'min_completeness' | 'exclude_conflicts' | 'min_confidence'
    >) => {
        setSegmentId(item.segment_id)
        setName(item.name || item.segment_id)
        setDescription(item.description || '')
        setEntityKind(item.entity_kind || '')
        setFilterSql(item.filter_sql === '1 = 1' ? '' : item.filter_sql || '')
        setMinCompleteness(
            item.min_completeness !== null && item.min_completeness !== undefined
                ? String(item.min_completeness)
                : '',
        )
        setExcludeConflicts(Boolean(item.exclude_conflicts))
        setMinConfidence(
            item.min_confidence !== null && item.min_confidence !== undefined
                ? String(item.min_confidence)
                : '',
        )
    }

    return (
        <div className="space-y-4">
            {/* Zero-PII AI Segment Discovery */}
            <div className="surface-panel p-4 space-y-3">
                <div className="flex flex-wrap items-center justify-between gap-2">
                    <div>
                        <div className="flex items-center gap-2">
                            <Sparkles className="w-4 h-4 text-accent" />
                            <h3 className="text-sm font-semibold text-ink">Zero-PII AI Segment Discovery</h3>
                        </div>
                        <p className="text-xs text-ink-muted mt-0.5">
                            Uses sanitized semantic metadata only; every proposed SQL predicate is verified against live warehouse dry-run counts.
                        </p>
                    </div>
                    <span className="badge-neutral text-[11px]">
                        {catalog.pii_excluded_columns.length} PII cols shielded
                    </span>
                </div>

                <div className="flex flex-wrap gap-2">
                    <input
                        type="text"
                        value={goal}
                        onChange={(e) => setGoal(e.target.value)}
                        placeholder="Describe a target cohort, account list, risk group, or entity segment..."
                        className="input-field flex-1 min-w-[260px]"
                    />
                    <button
                        type="button"
                        onClick={() => suggestMut.mutate()}
                        disabled={suggestMut.isPending || goal.trim().length < 3}
                        className="btn-primary text-xs"
                    >
                        <Sparkles className="w-3.5 h-3.5" />
                        {suggestMut.isPending ? 'Analyzing...' : 'Suggest Segments'}
                    </button>
                </div>

                {suggestions.length > 0 && (
                    <div className="grid grid-cols-1 md:grid-cols-2 gap-3 pt-1">
                        {suggestions.map((s) => (
                            <div key={s.segment_id} className="surface-subtle p-3 space-y-2">
                                <div className="flex items-start justify-between gap-2">
                                    <div>
                                        <div className="text-xs font-semibold text-ink">{s.name}</div>
                                        <div className="text-[11px] font-mono text-ink-subtle">
                                            {s.segment_id} · {s.entity_kind || 'all kinds'}
                                        </div>
                                    </div>
                                    <span
                                        className={
                                            s.validation_status === 'valid' ? 'badge-success' : 'badge-danger'
                                        }
                                    >
                                        {s.validation_status === 'valid'
                                            ? `${s.preview?.matched_after_gates ?? 0} matched`
                                            : 'rejected'}
                                    </span>
                                </div>
                                <code className="block p-2 rounded bg-surface border border-line text-[11px] font-mono text-ink-secondary overflow-x-auto">
                                    {s.filter_sql || '1 = 1'}
                                </code>
                                {s.rationale && <p className="text-[11px] text-ink-muted">{s.rationale}</p>}
                                {s.validation_error && (
                                    <p className="text-[11px] text-status-danger">{s.validation_error}</p>
                                )}
                                <div className="flex justify-end">
                                    <button
                                        type="button"
                                        onClick={() => {
                                            loadIntoBuilder(s)
                                            if (s.preview) setPreview(s.preview)
                                        }}
                                        className="btn-secondary text-xs"
                                    >
                                        Load in Builder
                                    </button>
                                </div>
                            </div>
                        ))}
                    </div>
                )}
            </div>

            {/* Segment Builder & Live Dry-Run Preview */}
            <div className="grid grid-cols-1 lg:grid-cols-12 gap-4">
                <div className="surface-panel p-4 space-y-3 lg:col-span-7">
                    <h3 className="text-sm font-semibold text-ink">Governed Segment Builder</h3>
                    <div className="grid grid-cols-1 sm:grid-cols-3 gap-2.5">
                        <div>
                            <label className="block text-[11px] font-medium text-ink-muted mb-1">
                                Segment ID
                            </label>
                            <input
                                type="text"
                                value={segmentId}
                                onChange={(e) => setSegmentId(e.target.value)}
                                placeholder="e.g. high_priority_cohort"
                                className="input-field font-mono text-xs"
                            />
                        </div>
                        <div>
                            <label className="block text-[11px] font-medium text-ink-muted mb-1">Name</label>
                            <input
                                type="text"
                                value={name}
                                onChange={(e) => setName(e.target.value)}
                                placeholder="Human-readable name"
                                className="input-field text-xs"
                            />
                        </div>
                        <div>
                            <label className="block text-[11px] font-medium text-ink-muted mb-1">
                                Entity Kind
                            </label>
                            <select
                                value={entityKind}
                                onChange={(e) => setEntityKind(e.target.value)}
                                className="input-field text-xs"
                            >
                                <option value="">All entity kinds</option>
                                {catalog.entity_kinds.map((ek) => (
                                    <option key={ek.entity_kind} value={ek.entity_kind}>
                                        {ek.entity_kind}
                                    </option>
                                ))}
                            </select>
                        </div>
                    </div>

                    <div>
                        <label className="block text-[11px] font-medium text-ink-muted mb-1">
                            Read-Only SQL WHERE Predicate
                        </label>
                        <textarea
                            rows={2}
                            value={filterSql}
                            onChange={(e) => setFilterSql(e.target.value)}
                            placeholder="Optional SQL predicate over non-PII columns (leave blank for all rows)"
                            className="input-field font-mono text-xs"
                        />
                        {safeColumns.length > 0 && (
                            <div className="flex flex-wrap gap-1 mt-1.5">
                                {safeColumns.slice(0, 14).map((col) => (
                                    <button
                                        key={col}
                                        type="button"
                                        onClick={() =>
                                            setFilterSql((prev) => (prev ? `${prev} ${col}` : col))
                                        }
                                        className="px-1.5 py-0.5 rounded bg-subtle hover:bg-hover border border-line text-[11px] font-mono text-ink-secondary"
                                    >
                                        + {col}
                                    </button>
                                ))}
                            </div>
                        )}
                    </div>

                    <div className="grid grid-cols-1 sm:grid-cols-3 gap-2.5 pt-1">
                        <div>
                            <label className="block text-[11px] font-medium text-ink-muted mb-1">
                                Min Completeness (0–1)
                            </label>
                            <input
                                type="number"
                                step="0.05"
                                min="0"
                                max="1"
                                value={minCompleteness}
                                onChange={(e) => setMinCompleteness(e.target.value)}
                                placeholder="e.g. 0.7"
                                className="input-field text-xs tabular-nums"
                            />
                        </div>
                        <div>
                            <label className="block text-[11px] font-medium text-ink-muted mb-1">
                                Min Confidence (0–1)
                            </label>
                            <input
                                type="number"
                                step="0.05"
                                min="0"
                                max="1"
                                value={minConfidence}
                                onChange={(e) => setMinConfidence(e.target.value)}
                                placeholder="e.g. 0.8"
                                className="input-field text-xs tabular-nums"
                            />
                        </div>
                        <label className="flex items-center gap-2 pt-5 text-xs text-ink-secondary cursor-pointer">
                            <input
                                type="checkbox"
                                checked={excludeConflicts}
                                onChange={(e) => setExcludeConflicts(e.target.checked)}
                                className="rounded border-line-strong"
                            />
                            Exclude attribute conflicts
                        </label>
                    </div>

                    <div className="flex flex-wrap items-center justify-end gap-2 pt-2 border-t border-line">
                        <button
                            type="button"
                            onClick={() => previewMut.mutate()}
                            disabled={previewMut.isPending}
                            className="btn-secondary text-xs"
                        >
                            <Play className="w-3.5 h-3.5" />
                            {previewMut.isPending ? 'Running Preview...' : 'Preview Counts'}
                        </button>
                        <button
                            type="button"
                            onClick={() => saveMut.mutate(false)}
                            disabled={saveMut.isPending || !segmentId.trim()}
                            className="btn-secondary text-xs"
                        >
                            <Plus className="w-3.5 h-3.5" />
                            Save Definition
                        </button>
                        <button
                            type="button"
                            onClick={() => saveMut.mutate(true)}
                            disabled={saveMut.isPending || !segmentId.trim()}
                            className="btn-primary text-xs"
                        >
                            <Database className="w-3.5 h-3.5" />
                            Save & Materialize
                        </button>
                    </div>
                </div>

                {/* Live Dry-Run Breakdown */}
                <div className="surface-panel p-4 space-y-3 lg:col-span-5">
                    <h3 className="text-sm font-semibold text-ink">Dry-Run Quality Gate Breakdown</h3>
                    {preview ? (
                        <div className="space-y-3">
                            <div className="surface-subtle p-3 flex items-baseline justify-between">
                                <div>
                                    <div className="text-[11px] uppercase tracking-wider text-ink-muted font-semibold">
                                        Matched After Gates
                                    </div>
                                    <div className="text-2xl font-semibold text-ink tabular-nums">
                                        {preview.matched_after_gates.toLocaleString()}{' '}
                                        <span className="text-xs font-normal text-ink-muted">
                                            / {preview.total_profiles.toLocaleString()} profiles
                                        </span>
                                    </div>
                                </div>
                                <span className="badge-accent tabular-nums">
                                    {(preview.match_rate * 100).toFixed(1)}%
                                </span>
                            </div>

                            <div className="grid grid-cols-2 gap-2 text-xs">
                                <div className="surface-subtle px-2.5 py-2">
                                    <div className="text-ink-muted">Before Quality Gates</div>
                                    <div className="font-semibold text-ink tabular-nums">
                                        {preview.matched_before_gates.toLocaleString()}
                                    </div>
                                </div>
                                <div className="surface-subtle px-2.5 py-2">
                                    <div className="text-ink-muted">Excluded by Conflicts</div>
                                    <div className="font-semibold text-status-warning tabular-nums">
                                        {preview.excluded_by_conflicts.toLocaleString()}
                                    </div>
                                </div>
                                <div className="surface-subtle px-2.5 py-2">
                                    <div className="text-ink-muted">Excluded by Completeness</div>
                                    <div className="font-semibold text-ink tabular-nums">
                                        {preview.excluded_by_completeness.toLocaleString()}
                                    </div>
                                </div>
                                <div className="surface-subtle px-2.5 py-2">
                                    <div className="text-ink-muted">Excluded by Confidence</div>
                                    <div className="font-semibold text-ink tabular-nums">
                                        {preview.excluded_by_confidence.toLocaleString()}
                                    </div>
                                </div>
                            </div>

                            {preview.entity_kind_breakdown.length > 0 && (
                                <div className="flex flex-wrap gap-1.5">
                                    {preview.entity_kind_breakdown.map((b) => (
                                        <span key={b.entity_kind} className="badge-neutral font-mono">
                                            {b.entity_kind}: {b.count}
                                        </span>
                                    ))}
                                </div>
                            )}
                        </div>
                    ) : (
                        <div className="py-10 text-center text-xs text-ink-muted">
                            Click <strong>Preview Counts</strong> or load an AI suggestion to inspect gate filtering without scanning PII.
                        </div>
                    )}
                </div>
            </div>

            {/* Saved Segments Table */}
            <div className="surface-panel overflow-x-auto">
                <div className="px-4 py-3 border-b border-line flex items-center justify-between">
                    <h3 className="text-sm font-semibold text-ink">
                        Saved Governed Segments ({savedSegments.length})
                    </h3>
                    {loadingSaved && <span className="text-xs text-ink-muted">Refreshing...</span>}
                </div>
                <table className="w-full border-collapse">
                    <thead>
                        <tr>
                            <th className="table-th">Segment</th>
                            <th className="table-th">Scope</th>
                            <th className="table-th">Predicate</th>
                            <th className="table-th">Gates</th>
                            <th className="table-th text-right">Actions</th>
                        </tr>
                    </thead>
                    <tbody>
                        {savedSegments.map((seg) => (
                            <tr key={seg.segment_id} className="hover:bg-subtle/60">
                                <td className="table-td">
                                    <div className="font-mono text-xs font-semibold text-ink">{seg.segment_id}</div>
                                    <div className="text-[11px] text-ink-muted">{seg.name}</div>
                                </td>
                                <td className="table-td text-xs">
                                    <span className="badge-neutral font-mono">{seg.entity_kind || 'all'}</span>
                                    <span className="text-[11px] text-ink-subtle ml-1">lens: {seg.lens_id}</span>
                                </td>
                                <td className="table-td">
                                    <code className="text-xs font-mono text-ink-secondary">{seg.filter_sql}</code>
                                </td>
                                <td className="table-td text-xs tabular-nums">
                                    {[
                                        seg.min_completeness !== null && seg.min_completeness !== undefined
                                            ? `comp >= ${seg.min_completeness}`
                                            : null,
                                        seg.exclude_conflicts ? 'no conflicts' : null,
                                        seg.min_confidence !== null && seg.min_confidence !== undefined
                                            ? `conf >= ${seg.min_confidence}`
                                            : null,
                                    ]
                                        .filter(Boolean)
                                        .join(' · ') || 'None'}
                                </td>
                                <td className="table-td text-right whitespace-nowrap space-x-1.5">
                                    <button
                                        type="button"
                                        onClick={() => loadIntoBuilder(seg)}
                                        className="btn-ghost text-xs"
                                    >
                                        Load
                                    </button>
                                    <button
                                        type="button"
                                        onClick={() => materializeMut.mutate(seg.segment_id)}
                                        disabled={materializeMut.isPending}
                                        className="btn-secondary text-xs"
                                    >
                                        Materialize
                                    </button>
                                    <button
                                        type="button"
                                        onClick={() => deleteMut.mutate(seg.segment_id)}
                                        disabled={deleteMut.isPending}
                                        className="btn-danger text-xs"
                                        title={`Delete ${seg.segment_id}`}
                                    >
                                        <Trash2 className="w-3.5 h-3.5" />
                                    </button>
                                </td>
                            </tr>
                        ))}
                        {savedSegments.length === 0 && (
                            <tr>
                                <td colSpan={5} className="table-td text-center py-6 text-ink-muted">
                                    No saved segments yet. Use AI Segment Discovery or the Builder above to create one.
                                </td>
                            </tr>
                        )}
                    </tbody>
                </table>
            </div>
        </div>
    )
}
