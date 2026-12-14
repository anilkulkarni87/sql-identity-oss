import { useEffect, useState } from 'react'
import { Link2, Plus, Sparkles, Trash2 } from 'lucide-react'
import { ExternalEdgeSource } from '../types'
import { api } from '../api/client'

interface ExternalEdgesEditorProps {
    externalEdges: ExternalEdgeSource[]
    onChange: (next: ExternalEdgeSource[]) => void
}

export default function ExternalEdgesEditor({ externalEdges, onChange }: ExternalEdgesEditorProps) {
    const [tables, setTables] = useState<string[]>([])
    const [id, setId] = useState('')
    const [table, setTable] = useState('')
    const [edgeType, setEdgeType] = useState('EXT_SPLINK')
    const [leftKey, setLeftKey] = useState('')
    const [rightKey, setRightKey] = useState('')
    const [leftSource, setLeftSource] = useState('')
    const [rightSource, setRightSource] = useState('')
    const [scoreExpr, setScoreExpr] = useState('')
    const [minScore, setMinScore] = useState('0.90')
    const [maxDegree, setMaxDegree] = useState('25')

    useEffect(() => {
        api.discoverTables()
            .then((res) => setTables(res.tables || []))
            .catch(() => setTables([]))
    }, [])

    const applySplinkPreset = () => {
        if (!id.trim()) setId('splink_person_links')
        setEdgeType('EXT_SPLINK')
        setLeftKey('unique_id_l')
        setRightKey('unique_id_r')
        setLeftSource('source_dataset_l')
        setRightSource('source_dataset_r')
        setScoreExpr('match_probability')
        setMinScore('0.90')
        setMaxDegree('25')
    }

    const handleAdd = () => {
        const cleanId = id.trim().replace(/[^a-zA-Z0-9_]/g, '_')
        const cleanTable = table.trim()
        const cleanType = edgeType.trim().toUpperCase().replace(/[^A-Z0-9_]/g, '_') || 'EXT_ML'
        const lk = leftKey.trim()
        const rk = rightKey.trim()
        if (!cleanId || !cleanTable || !lk || !rk) return

        const parsedMin = Math.min(1, Math.max(0, parseFloat(minScore) || 0.85))
        const parsedDeg = Math.max(1, parseInt(maxDegree, 10) || 25)
        const nextItem: ExternalEdgeSource = {
            id: cleanId,
            table: cleanTable,
            edge_type: cleanType,
            left_entity_key: lk,
            right_entity_key: rk,
            ...(leftSource.trim() ? { left_source: leftSource.trim() } : {}),
            ...(rightSource.trim() ? { right_source: rightSource.trim() } : {}),
            ...(scoreExpr.trim() ? { score_expr: scoreExpr.trim() } : {}),
            min_score: parsedMin,
            max_degree: parsedDeg,
            is_active: true,
        }
        onChange([...externalEdges.filter((e) => e.id !== cleanId), nextItem])
        setId('')
        setTable('')
        setLeftKey('')
        setRightKey('')
        setLeftSource('')
        setRightSource('')
        setScoreExpr('')
    }

    const handleRemove = (idx: number) => {
        onChange(externalEdges.filter((_, i) => i !== idx))
    }

    return (
        <div className="surface-panel p-4 space-y-4">
            <div className="flex flex-wrap items-start justify-between gap-2">
                <div>
                    <h3 className="text-[13px] font-semibold text-ink flex items-center gap-1.5">
                        <Link2 className="w-4 h-4 text-accent" />
                        External Scored Edge Sources (BYO Splink / Zingg / ML)
                    </h3>
                    <p className="text-xs text-ink-muted mt-0.5">
                        Ingest external scored entity-pair tables directly into IDR before Label Propagation — inheriting{' '}
                        <code className="font-mono">DO_NOT_LINK</code>, <code className="font-mono">ISOLATE</code>,{' '}
                        <code className="font-mono">entity_kind</code> isolation, and Multi-Lens{' '}
                        <code className="font-mono">min_edge_score</code> thresholds.
                    </p>
                </div>
                <button
                    type="button"
                    onClick={applySplinkPreset}
                    className="btn-secondary text-xs shrink-0"
                    title="Populate standard Splink scored pair column names"
                >
                    <Sparkles className="w-3.5 h-3.5 text-accent" />
                    Splink Column Preset
                </button>
            </div>

            <div className="grid grid-cols-1 sm:grid-cols-3 gap-2.5 bg-subtle p-3 rounded-md border border-line text-xs">
                <div>
                    <label className="text-[11px] text-ink-muted block mb-1">Source ID</label>
                    <input
                        type="text"
                        value={id}
                        onChange={(e) => setId(e.target.value)}
                        placeholder="splink_person_links"
                        className="input-field w-full font-mono text-xs"
                    />
                </div>
                <div>
                    <label className="text-[11px] text-ink-muted block mb-1">Pair Table FQN</label>
                    <input
                        type="text"
                        list="external-edge-tables"
                        value={table}
                        onChange={(e) => setTable(e.target.value)}
                        placeholder="ml.splink_scored_pairs"
                        className="input-field w-full font-mono text-xs"
                    />
                    <datalist id="external-edge-tables">
                        {tables.map((t) => (
                            <option key={t} value={t} />
                        ))}
                    </datalist>
                </div>
                <div>
                    <label className="text-[11px] text-ink-muted block mb-1">Edge Type Label</label>
                    <input
                        type="text"
                        value={edgeType}
                        onChange={(e) => setEdgeType(e.target.value)}
                        placeholder="EXT_SPLINK"
                        className="input-field w-full font-mono text-xs"
                    />
                </div>

                <div>
                    <label className="text-[11px] text-ink-muted block mb-1">Left Key Expr</label>
                    <input
                        type="text"
                        value={leftKey}
                        onChange={(e) => setLeftKey(e.target.value)}
                        placeholder="unique_id_l"
                        className="input-field w-full font-mono text-xs"
                    />
                </div>
                <div>
                    <label className="text-[11px] text-ink-muted block mb-1">Right Key Expr</label>
                    <input
                        type="text"
                        value={rightKey}
                        onChange={(e) => setRightKey(e.target.value)}
                        placeholder="unique_id_r"
                        className="input-field w-full font-mono text-xs"
                    />
                </div>
                <div>
                    <label className="text-[11px] text-ink-muted block mb-1">Score Expr (optional)</label>
                    <input
                        type="text"
                        value={scoreExpr}
                        onChange={(e) => setScoreExpr(e.target.value)}
                        placeholder="match_probability"
                        className="input-field w-full font-mono text-xs"
                    />
                </div>

                <div>
                    <label className="text-[11px] text-ink-muted block mb-1">Left Source (optional)</label>
                    <input
                        type="text"
                        value={leftSource}
                        onChange={(e) => setLeftSource(e.target.value)}
                        placeholder="source_dataset_l or crm"
                        className="input-field w-full font-mono text-xs"
                    />
                </div>
                <div>
                    <label className="text-[11px] text-ink-muted block mb-1">Right Source (optional)</label>
                    <input
                        type="text"
                        value={rightSource}
                        onChange={(e) => setRightSource(e.target.value)}
                        placeholder="source_dataset_r or ecom"
                        className="input-field w-full font-mono text-xs"
                    />
                </div>
                <div className="grid grid-cols-2 gap-2">
                    <div>
                        <label className="text-[11px] text-ink-muted block mb-1">Min Score</label>
                        <input
                            type="number"
                            min="0"
                            max="1"
                            step="0.01"
                            value={minScore}
                            onChange={(e) => setMinScore(e.target.value)}
                            className="input-field w-full font-mono text-xs"
                        />
                    </div>
                    <div>
                        <label className="text-[11px] text-ink-muted block mb-1">Max Degree</label>
                        <input
                            type="number"
                            min="1"
                            value={maxDegree}
                            onChange={(e) => setMaxDegree(e.target.value)}
                            className="input-field w-full font-mono text-xs"
                        />
                    </div>
                </div>
            </div>

            <div className="flex justify-end">
                <button
                    type="button"
                    onClick={handleAdd}
                    disabled={!id.trim() || !table.trim() || !leftKey.trim() || !rightKey.trim()}
                    className="btn-primary text-xs"
                >
                    <Plus className="w-3.5 h-3.5" />
                    Add External Edge Source
                </button>
            </div>

            {externalEdges.length > 0 ? (
                <div className="divide-y divide-line border border-line rounded-md overflow-hidden">
                    {externalEdges.map((ext, idx) => (
                        <div key={`${ext.id}-${idx}`} className="flex items-center justify-between bg-surface px-3 py-2 text-xs gap-2">
                            <div className="flex flex-wrap items-center gap-2 min-w-0">
                                <span className="font-mono font-semibold text-ink">{ext.id}</span>
                                <span className="badge-warning border-dashed font-mono">{ext.edge_type}</span>
                                <span className="font-mono text-ink-muted truncate">{ext.table}</span>
                                <span className="badge-neutral font-mono">
                                    min ≥ {(ext.min_score ?? 0.85).toFixed(2)}
                                </span>
                                <span className="badge-neutral font-mono">max_deg {ext.max_degree ?? 25}</span>
                            </div>
                            <button
                                type="button"
                                onClick={() => handleRemove(idx)}
                                aria-label={`Delete external edge source ${ext.id}`}
                                className="text-status-danger hover:underline text-xs inline-flex items-center gap-1 shrink-0"
                            >
                                <Trash2 className="w-3.5 h-3.5" />
                                Remove
                            </button>
                        </div>
                    ))}
                </div>
            ) : (
                <div className="text-center p-6 border border-dashed border-line-strong rounded-md text-xs text-ink-muted">
                    No external edge sources configured. Add a Splink, Zingg, or ML scored pair table above if you want external probabilistic links ingested alongside deterministic rules.
                </div>
            )}
        </div>
    )
}
