import { useEffect, useState } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { AlertTriangle, CheckCircle2, GitCompareArrows, History, Loader2, RotateCcw } from 'lucide-react'
import {
    fetchGraphCommits,
    fetchGraphDiff,
    GraphDiffResponse,
    rollbackGraphRun,
    RollbackResponse,
} from '../../api/graphHistory'
import { useToast } from '../../components/Toast'

export default function GraphHistoryPanel() {
    const { toast } = useToast()
    const queryClient = useQueryClient()
    const [runA, setRunA] = useState<string>('')
    const [runB, setRunB] = useState<string>('current')
    const [diff, setDiff] = useState<GraphDiffResponse | null>(null)
    const [diffLoading, setDiffLoading] = useState(false)
    const [rbPreview, setRbPreview] = useState<RollbackResponse | null>(null)
    const [rbLoading, setRbLoading] = useState(false)
    const [restoreConfig, setRestoreConfig] = useState(false)

    const { data: commits = [], isLoading } = useQuery({
        queryKey: ['graphCommits'],
        queryFn: () => fetchGraphCommits(20),
    })

    useEffect(() => {
        if (commits.length === 0) return
        if (!runA) {
            const fallback = commits.length >= 2 ? commits[1].run_id : commits[0].run_id
            setRunA(fallback)
        }
    }, [commits, runA])

    if (isLoading || commits.length === 0) {
        return null
    }

    const handleCompare = async () => {
        if (!runA) return
        setDiffLoading(true)
        setRbPreview(null)
        try {
            const res = await fetchGraphDiff({ run_a: runA, run_b: runB || 'current', limit: 30 })
            setDiff(res)
        } catch (err) {
            toast('error', err instanceof Error ? err.message : 'Failed to compare graph snapshots')
        } finally {
            setDiffLoading(false)
        }
    }

    const handlePreviewRollback = async () => {
        if (!runA || runA === 'current') return
        setRbLoading(true)
        try {
            const preview = await rollbackGraphRun(runA, { dry_run: true, restore_config: restoreConfig })
            setRbPreview(preview)
            setDiff(preview.diff)
        } catch (err) {
            toast('error', err instanceof Error ? err.message : 'Rollback preview failed')
        } finally {
            setRbLoading(false)
        }
    }

    const handleConfirmRollback = async () => {
        if (!rbPreview) return
        setRbLoading(true)
        try {
            const res = await rollbackGraphRun(rbPreview.target_run_id, {
                dry_run: false,
                restore_config: restoreConfig,
            })
            toast(
                'success',
                `Rolled back to ${res.target_run_id} (${res.entities_restored ?? 0} entities restored).`
            )
            setRbPreview(null)
            await queryClient.invalidateQueries({ queryKey: ['runs'] })
            await queryClient.invalidateQueries({ queryKey: ['graphCommits'] })
        } catch (err) {
            toast('error', err instanceof Error ? err.message : 'Rollback failed')
        } finally {
            setRbLoading(false)
        }
    }

    return (
        <section className="rounded-lg border border-line bg-surface p-4 space-y-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex items-center gap-2">
                    <History className="w-4 h-4 text-accent" />
                    <div>
                        <h2 className="text-sm font-semibold text-ink">
                            Graph History, Diff &amp; Rollback
                        </h2>
                        <p className="text-xs text-ink-muted">
                            {commits.length} saved membership snapshot{commits.length === 1 ? '' : 's'} ready to compare or restore.
                        </p>
                    </div>
                </div>
                <label className="inline-flex items-center gap-1.5 text-xs text-ink-secondary cursor-pointer">
                    <input
                        type="checkbox"
                        checked={restoreConfig}
                        onChange={(e) => setRestoreConfig(e.target.checked)}
                        className="accent-accent"
                    />
                    Also restore config snapshot
                </label>
            </div>

            <div className="flex flex-wrap items-center gap-2">
                <select
                    aria-label="Select base snapshot run"
                    value={runA}
                    onChange={(e) => {
                        setRunA(e.target.value)
                        setRbPreview(null)
                    }}
                    className="input-field text-xs font-mono w-auto min-w-[210px]"
                >
                    {commits.map((c) => (
                        <option key={c.run_id} value={c.run_id}>
                            {c.run_id} ({c.cluster_count} clusters{c.is_current ? ' · current' : ''})
                        </option>
                    ))}
                </select>

                <span className="text-xs text-ink-muted">→</span>

                <select
                    aria-label="Select target snapshot run"
                    value={runB}
                    onChange={(e) => setRunB(e.target.value)}
                    className="input-field text-xs font-mono w-auto min-w-[180px]"
                >
                    <option value="current">current (live)</option>
                    {commits.map((c) => (
                        <option key={c.run_id} value={c.run_id}>
                            {c.run_id} ({c.cluster_count} clusters)
                        </option>
                    ))}
                </select>

                <button
                    type="button"
                    onClick={handleCompare}
                    disabled={diffLoading || !runA}
                    className="btn-secondary text-xs"
                >
                    {diffLoading ? <Loader2 className="w-3.5 h-3.5 animate-spin" /> : <GitCompareArrows className="w-3.5 h-3.5 text-accent" />}
                    Compare Runs
                </button>

                <button
                    type="button"
                    onClick={handlePreviewRollback}
                    disabled={rbLoading || !runA || runA === 'current'}
                    className="btn-secondary text-xs"
                >
                    {rbLoading ? <Loader2 className="w-3.5 h-3.5 animate-spin" /> : <RotateCcw className="w-3.5 h-3.5 text-status-warning" />}
                    Preview Rollback to Base
                </button>
            </div>

            {rbPreview && (
                <div className="rounded-md border border-status-warning/40 bg-status-warning/10 p-3 flex flex-wrap items-center justify-between gap-2">
                    <div className="flex items-center gap-2 text-xs text-ink">
                        <AlertTriangle className="w-4 h-4 text-status-warning shrink-0" />
                        <span>
                            Ready to restore <span className="font-mono font-semibold">{rbPreview.target_run_id}</span>:{' '}
                            <strong>{rbPreview.diff.entities_moved.toLocaleString()}</strong> moved entities, cluster delta{' '}
                            <strong>{rbPreview.diff.cluster_delta >= 0 ? `+${rbPreview.diff.cluster_delta}` : rbPreview.diff.cluster_delta}</strong>.
                        </span>
                    </div>
                    <div className="flex items-center gap-2">
                        <button
                            type="button"
                            onClick={() => setRbPreview(null)}
                            className="btn-secondary text-xs"
                        >
                            Cancel
                        </button>
                        <button
                            type="button"
                            onClick={handleConfirmRollback}
                            disabled={rbLoading}
                            className="btn-primary text-xs"
                        >
                            {rbLoading ? <Loader2 className="w-3.5 h-3.5 animate-spin" /> : <CheckCircle2 className="w-3.5 h-3.5" />}
                            Confirm Rollback
                        </button>
                    </div>
                </div>
            )}

            {diff && (
                <div className="space-y-2.5 pt-1">
                    <div className="grid grid-cols-2 sm:grid-cols-4 gap-2">
                        <div className="rounded border border-line bg-subtle px-2.5 py-2">
                            <div className="text-[11px] text-ink-muted">Entities Moved</div>
                            <div className="text-sm font-mono font-semibold text-ink">
                                {diff.entities_moved.toLocaleString()} <span className="text-[11px] font-normal text-ink-muted">({diff.moved_pct.toFixed(1)}%)</span>
                            </div>
                        </div>
                        <div className="rounded border border-line bg-subtle px-2.5 py-2">
                            <div className="text-[11px] text-ink-muted">Cluster Delta</div>
                            <div className="text-sm font-mono font-semibold text-ink">
                                {diff.cluster_delta >= 0 ? `+${diff.cluster_delta}` : diff.cluster_delta}
                            </div>
                        </div>
                        <div className="rounded border border-line bg-subtle px-2.5 py-2">
                            <div className="text-[11px] text-ink-muted">Merges</div>
                            <div className="text-sm font-mono font-semibold text-ink">{diff.merges_count.toLocaleString()}</div>
                        </div>
                        <div className="rounded border border-line bg-subtle px-2.5 py-2">
                            <div className="text-[11px] text-ink-muted">Splits</div>
                            <div className="text-sm font-mono font-semibold text-ink">{diff.splits_count.toLocaleString()}</div>
                        </div>
                    </div>

                    {diff.sample_changes.length > 0 && (
                        <div className="max-h-48 overflow-auto rounded border border-line">
                            <table className="w-full text-left text-xs">
                                <thead className="bg-subtle border-b border-line sticky top-0">
                                    <tr>
                                        <th className="px-2.5 py-1.5 font-medium text-ink-muted">Change</th>
                                        <th className="px-2.5 py-1.5 font-medium text-ink-muted">Entity Key</th>
                                        <th className="px-2.5 py-1.5 font-medium text-ink-muted">Old Cluster</th>
                                        <th className="px-2.5 py-1.5 font-medium text-ink-muted">New Cluster</th>
                                    </tr>
                                </thead>
                                <tbody className="divide-y divide-line font-mono">
                                    {diff.sample_changes.map((c) => (
                                        <tr key={`${c.change_type}-${c.entity_key}`}>
                                            <td className="px-2.5 py-1 text-[11px]">{c.change_type}</td>
                                            <td className="px-2.5 py-1 text-ink">{c.entity_key}</td>
                                            <td className="px-2.5 py-1 text-ink-muted">{c.old_resolved_id || '—'}</td>
                                            <td className="px-2.5 py-1 text-accent">{c.new_resolved_id || '—'}</td>
                                        </tr>
                                    ))}
                                </tbody>
                            </table>
                        </div>
                    )}
                </div>
            )}
        </section>
    )
}
