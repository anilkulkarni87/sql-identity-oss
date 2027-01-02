import { useEffect, useMemo, useState } from 'react'
import { CheckCircle2, Loader2, SlidersHorizontal, Sparkles } from 'lucide-react'
import {
    applyProbabilisticThreshold,
    fetchProbabilisticSources,
    ProbabilisticSourceSummary,
    simulateProbabilisticThreshold,
    ThresholdSimulationResponse,
} from '../../api/diagnostics'
import { useToast } from '../../components/Toast'

function riskBadgeClasses(risk?: string) {
    if (risk === 'high') return 'text-status-danger border-status-danger/40 bg-status-danger/10'
    if (risk === 'medium') return 'text-status-warning border-status-warning/40 bg-status-warning/10'
    return 'text-status-success border-status-success/40 bg-status-success/10'
}

export default function ProbabilisticSliderPanel() {
    const { toast } = useToast()
    const [sources, setSources] = useState<ProbabilisticSourceSummary[]>([])
    const [selectedId, setSelectedId] = useState<string>('')
    const [minScore, setMinScore] = useState(0.85)
    const [maxDegree, setMaxDegree] = useState(25)
    const [sim, setSim] = useState<ThresholdSimulationResponse | null>(null)
    const [loading, setLoading] = useState(false)
    const [applying, setApplying] = useState(false)
    const [error, setError] = useState<string | null>(null)

    useEffect(() => {
        let active = true
        fetchProbabilisticSources()
            .then((list) => {
                if (!active) return
                setSources(list)
                if (list.length > 0) {
                    const preferred = list.find((s) => s.is_probabilistic_rule) || list[0]
                    setSelectedId(preferred.edge_source_id)
                    setMinScore(preferred.min_score)
                    setMaxDegree(preferred.max_degree)
                }
            })
            .catch(() => {
                // Warehouse may not have metadata tables initialized yet
            })
        return () => {
            active = false
        }
    }, [])

    useEffect(() => {
        if (!selectedId) return
        let cancelled = false
        const timer = window.setTimeout(() => {
            setLoading(true)
            setError(null)
            simulateProbabilisticThreshold({
                edge_source_id: selectedId,
                min_score: minScore,
                max_degree: maxDegree,
                include_curve: true,
            })
                .then((res) => {
                    if (!cancelled) setSim(res)
                })
                .catch((err) => {
                    if (!cancelled) setError(err instanceof Error ? err.message : 'Simulation failed')
                })
                .finally(() => {
                    if (!cancelled) setLoading(false)
                })
        }, 180)
        return () => {
            cancelled = true
            window.clearTimeout(timer)
        }
    }, [selectedId, minScore, maxDegree])

    const sparkline = useMemo(() => {
        const pts = sim?.curve || []
        if (pts.length < 2) return null
        const w = 260
        const h = 56
        const maxVal = Math.max(1, ...pts.map((p) => p.net_merges))
        const coords = pts.map((p, i) => {
            const x = (i / (pts.length - 1)) * w
            const y = h - 6 - (p.net_merges / maxVal) * (h - 14)
            return `${x.toFixed(1)},${y.toFixed(1)}`
        })
        const activeIdx = pts.reduce((best, p, idx) => {
            return Math.abs(p.min_score - minScore) < Math.abs(pts[best].min_score - minScore) ? idx : best
        }, 0)
        const ax = (activeIdx / (pts.length - 1)) * w
        const ay = h - 6 - (pts[activeIdx].net_merges / maxVal) * (h - 14)
        return { w, h, line: coords.join(' '), ax, ay, first: pts[0].min_score, last: pts[pts.length - 1].min_score }
    }, [sim, minScore])

    const handleApply = async () => {
        if (!selectedId) return
        setApplying(true)
        try {
            await applyProbabilisticThreshold({
                edge_source_id: selectedId,
                min_score: minScore,
                max_degree: maxDegree,
            })
            toast('success', `Saved threshold min_score=${minScore.toFixed(2)}, max_degree=${maxDegree} for ${selectedId}.`)
        } catch (err) {
            toast('error', err instanceof Error ? err.message : 'Failed to apply threshold')
        } finally {
            setApplying(false)
        }
    }

    if (sources.length === 0) {
        return null
    }

    return (
        <div className="rounded-lg border border-line bg-surface p-4 space-y-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex items-center gap-2">
                    <Sparkles className="w-4 h-4 text-accent" />
                    <div>
                        <h3 className="text-sm font-semibold text-ink">
                            Probabilistic Threshold Simulator
                        </h3>
                        <p className="text-xs text-ink-muted">
                            Preview merge volume and chain risk before applying a fuzzy score threshold.
                        </p>
                    </div>
                </div>

                {sources.length > 1 && (
                    <select
                        aria-label="Select probabilistic edge source"
                        value={selectedId}
                        onChange={(e) => {
                            const next = sources.find((s) => s.edge_source_id === e.target.value)
                            setSelectedId(e.target.value)
                            if (next) {
                                setMinScore(next.min_score)
                                setMaxDegree(next.max_degree)
                            }
                        }}
                        className="input-field text-xs py-1 px-2 w-auto"
                    >
                        {sources.map((s) => (
                            <option key={s.edge_source_id} value={s.edge_source_id}>
                                {s.edge_source_id} ({s.pairs_available.toLocaleString()} pairs)
                            </option>
                        ))}
                    </select>
                )}
            </div>

            <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
                <label className="space-y-1">
                    <div className="flex items-center justify-between text-xs">
                        <span className="text-ink-secondary flex items-center gap-1">
                            <SlidersHorizontal className="w-3 h-3" /> min_score
                        </span>
                        <span className="font-mono font-semibold text-ink">{minScore.toFixed(2)}</span>
                    </div>
                    <input
                        type="range"
                        min={0.5}
                        max={0.99}
                        step={0.01}
                        value={minScore}
                        onChange={(e) => setMinScore(Number(e.target.value))}
                        className="w-full accent-accent"
                    />
                </label>

                <label className="space-y-1">
                    <div className="flex items-center justify-between text-xs">
                        <span className="text-ink-secondary">max_degree cap</span>
                        <span className="font-mono font-semibold text-ink">{maxDegree}</span>
                    </div>
                    <input
                        type="range"
                        min={1}
                        max={100}
                        step={1}
                        value={maxDegree}
                        onChange={(e) => setMaxDegree(Number(e.target.value))}
                        className="w-full accent-accent"
                    />
                </label>
            </div>

            {error && <p className="text-xs text-status-danger">{error}</p>}

            <div className="grid grid-cols-2 sm:grid-cols-4 gap-2 pt-1">
                <div className="rounded border border-line bg-subtle px-2.5 py-2">
                    <div className="text-[11px] text-ink-muted">Net Merges</div>
                    <div className="text-sm font-mono font-semibold text-ink">
                        {loading ? '…' : (sim?.current.net_merges ?? 0).toLocaleString()}
                    </div>
                </div>
                <div className="rounded border border-line bg-subtle px-2.5 py-2">
                    <div className="text-[11px] text-ink-muted">Simulated Clusters</div>
                    <div className="text-sm font-mono font-semibold text-ink">
                        {loading ? '…' : (sim?.current.simulated_clusters ?? 0).toLocaleString()}
                    </div>
                </div>
                <div className="rounded border border-line bg-subtle px-2.5 py-2">
                    <div className="text-[11px] text-ink-muted">Max Cluster Size</div>
                    <div className="text-sm font-mono font-semibold text-ink">
                        {loading ? '…' : (sim?.current.max_cluster_size ?? 0).toLocaleString()}
                    </div>
                </div>
                <div className="rounded border border-line bg-subtle px-2.5 py-2">
                    <div className="text-[11px] text-ink-muted">Chain Risk</div>
                    <span
                        className={`inline-flex mt-0.5 px-1.5 py-0.5 rounded border text-[11px] font-medium uppercase ${riskBadgeClasses(sim?.current.chain_risk)}`}
                    >
                        {sim?.current.chain_risk || 'low'}
                    </span>
                </div>
            </div>

            <div className="flex flex-wrap items-center justify-between gap-3 pt-1">
                {sparkline ? (
                    <div className="flex items-center gap-2">
                        <svg width={sparkline.w} height={sparkline.h} className="overflow-visible">
                            <polyline
                                fill="none"
                                stroke="currentColor"
                                strokeWidth="2"
                                className="text-accent"
                                points={sparkline.line}
                            />
                            <circle cx={sparkline.ax} cy={sparkline.ay} r="4" className="fill-accent" />
                        </svg>
                        <div className="text-[10px] text-ink-muted leading-tight">
                            <div>Merges curve</div>
                            <div>
                                {sparkline.first.toFixed(2)} → {sparkline.last.toFixed(2)}
                            </div>
                        </div>
                    </div>
                ) : (
                    <div className="text-xs text-ink-muted">
                        {sim ? `${sim.pairs_sampled.toLocaleString()} candidate pairs loaded` : ''}
                    </div>
                )}

                <button
                    type="button"
                    onClick={handleApply}
                    disabled={applying || !selectedId}
                    className="btn-primary text-xs"
                >
                    {applying ? <Loader2 className="w-3.5 h-3.5 animate-spin" /> : <CheckCircle2 className="w-3.5 h-3.5" />}
                    Apply Threshold
                </button>
            </div>
        </div>
    )
}
