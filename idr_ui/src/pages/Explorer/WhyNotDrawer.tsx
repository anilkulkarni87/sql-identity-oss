import { useState } from 'react'
import { AlertTriangle, CheckCircle2, GitMerge, Link2, Loader2, Search, X } from 'lucide-react'
import { api } from '../../api/client'
import { diagnoseEntityPair, DiagnosePairResponse } from '../../api/diagnostics'
import { useToast } from '../../components/Toast'

interface WhyNotDrawerProps {
    open: boolean
    onClose: () => void
    defaultKeyA?: string
    onOverrideCreated?: () => void
}

export default function WhyNotDrawer({
    open,
    onClose,
    defaultKeyA = '',
    onOverrideCreated,
}: WhyNotDrawerProps) {
    const { toast } = useToast()
    const [keyA, setKeyA] = useState(defaultKeyA)
    const [keyB, setKeyB] = useState('')
    const [loading, setLoading] = useState(false)
    const [forcing, setForcing] = useState(false)
    const [error, setError] = useState<string | null>(null)
    const [result, setResult] = useState<DiagnosePairResponse | null>(null)

    if (!open) return null

    const runDiagnosis = async (e?: React.FormEvent) => {
        if (e) e.preventDefault()
        if (!keyA.trim() || !keyB.trim()) {
            setError('Enter both entity keys (e.g. crm:101 and orders:502).')
            return
        }
        setLoading(true)
        setError(null)
        try {
            const res = await diagnoseEntityPair(keyA, keyB)
            setResult(res)
        } catch (err) {
            setError(err instanceof Error ? err.message : 'Diagnosis failed')
        } finally {
            setLoading(false)
        }
    }

    const handleForceLink = async () => {
        if (!result) return
        setForcing(true)
        try {
            await api.manageOverride({
                action: 'add',
                override_type: 'FORCE_LINK',
                entity_key_a: result.entity_key_a,
                entity_key_b: result.entity_key_b,
                reason: `Created from Why-Not Debugger (${result.primary_reason})`,
            })
            toast('success', `Added FORCE_LINK override for ${result.entity_key_a} ↔ ${result.entity_key_b}.`)
            onOverrideCreated?.()
        } catch (err) {
            toast('error', err instanceof Error ? err.message : 'Failed to add FORCE_LINK override')
        } finally {
            setForcing(false)
        }
    }

    return (
        <div className="fixed inset-0 z-50 flex justify-end bg-black/30" role="dialog" aria-label="Why or Why Not Pair Debugger">
            <div className="w-full max-w-lg h-full bg-surface border-l border-line shadow-xl flex flex-col">
                <div className="px-4 py-3 border-b border-line flex items-center justify-between">
                    <div className="flex items-center gap-2">
                        <GitMerge className="w-4 h-4 text-accent" />
                        <div>
                            <h2 className="text-sm font-semibold text-ink">Why / Why Not? Debugger</h2>
                            <p className="text-[11px] text-ink-muted">
                                Deterministic gate-by-gate explanation (no LLM guesswork).
                            </p>
                        </div>
                    </div>
                    <button
                        type="button"
                        onClick={onClose}
                        aria-label="Close Why-Not drawer"
                        className="p-1.5 rounded text-ink-muted hover:text-ink hover:bg-hover"
                    >
                        <X className="w-4 h-4" />
                    </button>
                </div>

                <form onSubmit={runDiagnosis} className="p-4 border-b border-line space-y-2.5">
                    <div className="grid grid-cols-1 gap-2">
                        <input
                            type="text"
                            placeholder="Entity Key A (e.g. crm:101)"
                            value={keyA}
                            onChange={(e) => setKeyA(e.target.value)}
                            className="input-field text-xs font-mono"
                        />
                        <input
                            type="text"
                            placeholder="Entity Key B (e.g. orders:202)"
                            value={keyB}
                            onChange={(e) => setKeyB(e.target.value)}
                            className="input-field text-xs font-mono"
                        />
                    </div>
                    <button type="submit" disabled={loading} className="btn-primary text-xs w-full justify-center">
                        {loading ? <Loader2 className="w-3.5 h-3.5 animate-spin" /> : <Search className="w-3.5 h-3.5" />}
                        Diagnose Pair
                    </button>
                    {error && <p className="text-xs text-status-danger">{error}</p>}
                </form>

                <div className="flex-1 overflow-y-auto p-4 space-y-4">
                    {!result && !loading && (
                        <div className="text-xs text-ink-muted text-center py-10">
                            Enter any two <span className="font-mono">table_id:source_pk</span> entity keys to inspect their exact merge bridge or blocking rule.
                        </div>
                    )}

                    {result && (
                        <>
                            <div
                                className={`rounded-lg border p-3 space-y-1 ${
                                    result.status === 'MERGED'
                                        ? 'border-status-success/40 bg-status-success/10'
                                        : 'border-status-warning/40 bg-status-warning/10'
                                }`}
                            >
                                <div className="flex items-center justify-between gap-2">
                                    <span className="text-xs font-semibold flex items-center gap-1.5 text-ink">
                                        {result.status === 'MERGED' ? (
                                            <CheckCircle2 className="w-4 h-4 text-status-success" />
                                        ) : (
                                            <AlertTriangle className="w-4 h-4 text-status-warning" />
                                        )}
                                        {result.status} — <span className="font-mono">{result.primary_reason}</span>
                                    </span>
                                    {result.pii_masked && (
                                        <span className="text-[10px] px-1.5 py-0.5 rounded bg-subtle border border-line text-ink-muted">
                                            PII masked
                                        </span>
                                    )}
                                </div>
                                <p className="text-xs text-ink-secondary">{result.summary}</p>
                            </div>

                            {result.bridge_path.length > 0 && (
                                <div className="space-y-2">
                                    <h3 className="text-xs font-semibold text-ink">Shortest Bridge Path</h3>
                                    <div className="space-y-1.5">
                                        {result.bridge_path.map((edge, idx) => (
                                            <div key={`${edge.left_entity_key}-${edge.right_entity_key}-${idx}`} className="rounded border border-line bg-subtle p-2 text-xs font-mono">
                                                <div>{edge.left_entity_key} → {edge.right_entity_key}</div>
                                                <div className="text-[11px] text-ink-muted">
                                                    {edge.identifier_type} · score {edge.edge_score}
                                                    {edge.match_value ? ` · ${edge.match_value}` : ''}
                                                </div>
                                            </div>
                                        ))}
                                    </div>
                                </div>
                            )}

                            {result.findings.length > 0 && (
                                <div className="space-y-2">
                                    <h3 className="text-xs font-semibold text-ink">Diagnostic Gate Checklist</h3>
                                    <div className="space-y-2">
                                        {result.findings.map((f, idx) => (
                                            <div key={`${f.reason_code}-${idx}`} className="rounded border border-line bg-subtle p-2.5 space-y-1">
                                                <div className="text-xs font-mono font-semibold text-ink">{f.reason_code}</div>
                                                <p className="text-xs text-ink-secondary">{f.detail}</p>
                                                {f.suggestion && (
                                                    <p className="text-[11px] text-accent">Fix: {f.suggestion}</p>
                                                )}
                                            </div>
                                        ))}
                                    </div>
                                </div>
                            )}

                            {result.status === 'NOT_MERGED' && (
                                <button
                                    type="button"
                                    onClick={handleForceLink}
                                    disabled={forcing}
                                    className="btn-secondary text-xs w-full justify-center"
                                >
                                    {forcing ? <Loader2 className="w-3.5 h-3.5 animate-spin" /> : <Link2 className="w-3.5 h-3.5 text-accent" />}
                                    Create FORCE_LINK Override
                                </button>
                            )}
                        </>
                    )}
                </div>
            </div>
        </div>
    )
}
