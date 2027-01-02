import { useState } from 'react'
import { Link } from 'react-router-dom'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import {
    CheckCircle2, Database, Loader2, Plus, RefreshCw,
    Send, Trash2, UploadCloud, Zap
} from 'lucide-react'
import {
    fetchRealtimeStatus,
    flushRealtime,
    RealtimeResolveResult,
    resolveRealtime,
    syncRealtime,
} from '../api/realtime'
import { useToast } from '../components/Toast'

interface IdentifierPair {
    key: string
    value: string
}

interface LogEntry {
    timestamp: string
    entity_key: string
    resolved_id: string
    latency_ms: number
    status: string
}

export default function RealtimePlayground() {
    const { toast } = useToast()
    const queryClient = useQueryClient()

    const [entityKey, setEntityKey] = useState('crm:live_101')
    const [entityKind, setEntityKind] = useState('')
    const [pairs, setPairs] = useState<IdentifierPair[]>([
        { key: 'EMAIL', value: 'alice@example.com' },
        { key: 'PHONE', value: '+1 (555) 123-4567' },
    ])
    const [updateIndex, setUpdateIndex] = useState(false)
    const [includeProfile, setIncludeProfile] = useState(true)
    const [resolving, setResolving] = useState(false)
    const [syncing, setSyncing] = useState(false)
    const [flushing, setFlushing] = useState(false)
    const [lastResult, setLastResult] = useState<RealtimeResolveResult | null>(null)
    const [logs, setLogs] = useState<LogEntry[]>([])

    const { data: status, isLoading, refetch } = useQuery({
        queryKey: ['realtimeStatus'],
        queryFn: () => fetchRealtimeStatus(),
        retry: false,
    })

    const handleResolve = async (e: React.FormEvent) => {
        e.preventDefault()
        const identifiers: Record<string, string> = {}
        for (const p of pairs) {
            if (p.key.trim() && p.value.trim()) {
                identifiers[p.key.trim().toUpperCase()] = p.value.trim()
            }
        }
        if (!entityKey.trim() || Object.keys(identifiers).length === 0) {
            toast('error', 'Provide an entity_key and at least one identifier pair.')
            return
        }
        setResolving(true)
        const t0 = performance.now()
        try {
            const res = await resolveRealtime({
                entity_key: entityKey.trim(),
                identifiers,
                entity_kind: entityKind.trim() || undefined,
                update_index: updateIndex,
                include_profile: includeProfile,
            })
            const measured = typeof res.latency_ms === 'number' ? res.latency_ms : performance.now() - t0
            setLastResult({ ...res, latency_ms: measured })
            setLogs((prev) => [
                {
                    timestamp: new Date().toLocaleTimeString(),
                    entity_key: res.entity_key,
                    resolved_id: res.resolved_id,
                    latency_ms: measured,
                    status: String(res.match_status || (res.is_provisional ? 'PROVISIONAL' : 'MATCHED')),
                },
                ...prev.slice(0, 14),
            ])
            await queryClient.invalidateQueries({ queryKey: ['realtimeStatus'] })
        } catch (err) {
            toast('error', err instanceof Error ? err.message : 'Real-time lookup failed')
        } finally {
            setResolving(false)
        }
    }

    const handleSync = async (full: boolean) => {
        setSyncing(true)
        try {
            await syncRealtime(full)
            toast('success', `Completed ${full ? 'full' : 'incremental'} ServingStore sync.`)
            await refetch()
        } catch (err) {
            toast('error', err instanceof Error ? err.message : 'Sync failed')
        } finally {
            setSyncing(false)
        }
    }

    const handleFlush = async () => {
        setFlushing(true)
        try {
            await flushRealtime()
            toast('success', 'Flushed provisional events to write-back table.')
            await refetch()
        } catch (err) {
            toast('error', err instanceof Error ? err.message : 'Flush failed')
        } finally {
            setFlushing(false)
        }
    }

    const avgLatency = logs.length
        ? logs.reduce((sum, l) => sum + l.latency_ms, 0) / logs.length
        : null

    return (
        <div className="space-y-4">
            <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-3">
                <div>
                    <h1 className="text-[18px] font-semibold tracking-[-0.015em] text-ink flex items-center gap-2">
                        <Zap className="w-4 h-4 text-accent" />
                        Real-Time ServingStore Playground
                    </h1>
                    <p className="text-[13px] text-ink-muted mt-0.5">
                        Test sub-millisecond identity lookups, provisional writes, and incremental warehouse sync.
                    </p>
                </div>

                {status?.enabled && (
                    <div className="flex flex-wrap items-center gap-2">
                        <button
                            type="button"
                            onClick={() => handleSync(false)}
                            disabled={syncing}
                            className="btn-secondary text-xs"
                        >
                            {syncing ? <Loader2 className="w-3.5 h-3.5 animate-spin" /> : <RefreshCw className="w-3.5 h-3.5" />}
                            Incremental Sync
                        </button>
                        <button
                            type="button"
                            onClick={() => handleSync(true)}
                            disabled={syncing}
                            className="btn-secondary text-xs"
                        >
                            <Database className="w-3.5 h-3.5" />
                            Full Sync
                        </button>
                        <button
                            type="button"
                            onClick={handleFlush}
                            disabled={flushing}
                            className="btn-secondary text-xs"
                        >
                            {flushing ? <Loader2 className="w-3.5 h-3.5 animate-spin" /> : <UploadCloud className="w-3.5 h-3.5" />}
                            Flush Provisional
                        </button>
                    </div>
                )}
            </div>

            {isLoading && (
                <div className="rounded-lg border border-line bg-surface p-6 text-xs text-ink-muted flex items-center gap-2">
                    <Loader2 className="w-4 h-4 animate-spin" /> Checking ServingStore status…
                </div>
            )}

            {!isLoading && !status?.enabled && (
                <div className="rounded-lg border border-line bg-surface p-5 space-y-3">
                    <h2 className="text-sm font-semibold text-ink">Real-Time Resolution Is Currently Disabled</h2>
                    <p className="text-xs text-ink-secondary">
                        Enable the optional zero-infra SQLite WAL, Postgres, or Redis ServingStore in your config YAML or environment, then restart or sync.
                    </p>
                    <pre className="rounded-md bg-subtle border border-line p-3 text-xs font-mono overflow-x-auto text-ink">
{`# Option A: Environment variable
export IDR_REALTIME_ENABLED=1

# Option B: idr_config.yaml
realtime:
  enabled: true
  backend: sqlite   # sqlite | postgres | redis
  dsn: idr_realtime.db`}
                    </pre>
                    <button type="button" onClick={() => refetch()} className="btn-secondary text-xs">
                        <RefreshCw className="w-3.5 h-3.5" /> Re-check Status
                    </button>
                </div>
            )}

            {!isLoading && status?.enabled && (
                <>
                    <div className="grid grid-cols-2 sm:grid-cols-4 gap-3">
                        <div className="rounded-lg border border-line bg-surface p-3">
                            <div className="text-[11px] text-ink-muted">Backend</div>
                            <div className="text-sm font-mono font-semibold text-ink">{String(status.backend || 'sqlite')}</div>
                        </div>
                        <div className="rounded-lg border border-line bg-surface p-3">
                            <div className="text-[11px] text-ink-muted">Indexed Entities</div>
                            <div className="text-sm font-mono font-semibold text-ink">{Number(status.entities ?? 0).toLocaleString()}</div>
                        </div>
                        <div className="rounded-lg border border-line bg-surface p-3">
                            <div className="text-[11px] text-ink-muted">Identifier Keys</div>
                            <div className="text-sm font-mono font-semibold text-ink">{Number(status.identifier_keys ?? 0).toLocaleString()}</div>
                        </div>
                        <div className="rounded-lg border border-line bg-surface p-3">
                            <div className="text-[11px] text-ink-muted">Provisional Events</div>
                            <div className="text-sm font-mono font-semibold text-ink">{Number(status.provisional_events ?? 0).toLocaleString()}</div>
                        </div>
                    </div>

                    <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
                        <form onSubmit={handleResolve} className="rounded-lg border border-line bg-surface p-4 space-y-3">
                            <div className="flex items-center justify-between">
                                <h2 className="text-sm font-semibold text-ink">Resolve Entity</h2>
                                <button
                                    type="button"
                                    onClick={() => {
                                        setEntityKey('web:guest_42')
                                        setPairs([
                                            { key: 'EMAIL', value: 'demo.user@example.com' },
                                            { key: 'PHONE', value: '555-010-2020' },
                                        ])
                                    }}
                                    className="text-[11px] text-accent hover:underline"
                                >
                                    Load sample
                                </button>
                            </div>

                            <div className="grid grid-cols-1 sm:grid-cols-2 gap-2">
                                <label className="space-y-1">
                                    <span className="text-[11px] text-ink-muted">entity_key</span>
                                    <input
                                        type="text"
                                        value={entityKey}
                                        onChange={(e) => setEntityKey(e.target.value)}
                                        className="input-field text-xs font-mono"
                                    />
                                </label>
                                <label className="space-y-1">
                                    <span className="text-[11px] text-ink-muted">entity_kind (optional)</span>
                                    <input
                                        type="text"
                                        value={entityKind}
                                        onChange={(e) => setEntityKind(e.target.value)}
                                        placeholder="person"
                                        className="input-field text-xs font-mono"
                                    />
                                </label>
                            </div>

                            <div className="space-y-2">
                                <div className="flex items-center justify-between">
                                    <span className="text-[11px] text-ink-muted">Identifiers</span>
                                    <button
                                        type="button"
                                        onClick={() => setPairs((prev) => [...prev, { key: '', value: '' }])}
                                        className="inline-flex items-center gap-1 text-[11px] text-accent hover:underline"
                                    >
                                        <Plus className="w-3 h-3" /> Add row
                                    </button>
                                </div>
                                {pairs.map((pair, idx) => (
                                    <div key={idx} className="flex items-center gap-2">
                                        <input
                                            type="text"
                                            placeholder="EMAIL"
                                            value={pair.key}
                                            onChange={(e) =>
                                                setPairs((prev) =>
                                                    prev.map((p, i) => (i === idx ? { ...p, key: e.target.value } : p))
                                                )
                                            }
                                            className="input-field text-xs font-mono w-32"
                                        />
                                        <input
                                            type="text"
                                            placeholder="value"
                                            value={pair.value}
                                            onChange={(e) =>
                                                setPairs((prev) =>
                                                    prev.map((p, i) => (i === idx ? { ...p, value: e.target.value } : p))
                                                )
                                            }
                                            className="input-field text-xs font-mono flex-1"
                                        />
                                        {pairs.length > 1 && (
                                            <button
                                                type="button"
                                                aria-label="Remove identifier row"
                                                onClick={() => setPairs((prev) => prev.filter((_, i) => i !== idx))}
                                                className="p-1.5 rounded text-ink-muted hover:text-status-danger"
                                            >
                                                <Trash2 className="w-3.5 h-3.5" />
                                            </button>
                                        )}
                                    </div>
                                ))}
                            </div>

                            <div className="flex flex-wrap items-center gap-4 text-xs text-ink-secondary">
                                <label className="inline-flex items-center gap-1.5 cursor-pointer">
                                    <input
                                        type="checkbox"
                                        checked={updateIndex}
                                        onChange={(e) => setUpdateIndex(e.target.checked)}
                                        className="accent-accent"
                                    />
                                    Update index (write provisional)
                                </label>
                                <label className="inline-flex items-center gap-1.5 cursor-pointer">
                                    <input
                                        type="checkbox"
                                        checked={includeProfile}
                                        onChange={(e) => setIncludeProfile(e.target.checked)}
                                        className="accent-accent"
                                    />
                                    Include golden profile
                                </label>
                            </div>

                            <button type="submit" disabled={resolving} className="btn-primary text-xs w-full justify-center">
                                {resolving ? <Loader2 className="w-3.5 h-3.5 animate-spin" /> : <Send className="w-3.5 h-3.5" />}
                                Resolve Now
                            </button>
                        </form>

                        <div className="rounded-lg border border-line bg-surface p-4 space-y-3">
                            <div className="flex items-center justify-between">
                                <h2 className="text-sm font-semibold text-ink">Result</h2>
                                {lastResult?.latency_ms !== undefined && (
                                    <span className="badge-success font-mono">
                                        {lastResult.latency_ms.toFixed(2)} ms
                                    </span>
                                )}
                            </div>

                            {!lastResult ? (
                                <p className="text-xs text-ink-muted py-10 text-center">
                                    Run a lookup to inspect the resolved cluster ID, match status, and Golden Profile.
                                </p>
                            ) : (
                                <div className="space-y-3">
                                    <div className="rounded-md border border-line bg-subtle p-3 space-y-1">
                                        <div className="flex items-center justify-between text-xs">
                                            <span className="inline-flex items-center gap-1.5 font-semibold text-ink">
                                                <CheckCircle2 className="w-4 h-4 text-status-success" />
                                                {String(lastResult.match_status || (lastResult.is_provisional ? 'PROVISIONAL' : 'RESOLVED'))}
                                            </span>
                                            <Link
                                                to={`/explorer?cluster=${encodeURIComponent(lastResult.resolved_id)}`}
                                                className="font-mono text-accent hover:underline"
                                            >
                                                {lastResult.resolved_id}
                                            </Link>
                                        </div>
                                        <div className="text-[11px] font-mono text-ink-muted">
                                            entity_key: {lastResult.entity_key}
                                        </div>
                                    </div>

                                    {lastResult.golden_profile && (
                                        <div className="space-y-1">
                                            <div className="text-[11px] font-medium text-ink-muted">Golden Profile</div>
                                            <pre className="rounded border border-line bg-subtle p-2.5 text-[11px] font-mono overflow-auto max-h-40 text-ink">
                                                {JSON.stringify(lastResult.golden_profile, null, 2)}
                                            </pre>
                                        </div>
                                    )}
                                </div>
                            )}

                            {logs.length > 0 && (
                                <div className="space-y-1.5 pt-2 border-t border-line">
                                    <div className="flex items-center justify-between text-[11px] text-ink-muted">
                                        <span>Recent lookups ({logs.length})</span>
                                        {avgLatency !== null && (
                                            <span className="font-mono">avg {avgLatency.toFixed(2)} ms</span>
                                        )}
                                    </div>
                                    <div className="max-h-36 overflow-auto space-y-1">
                                        {logs.map((entry, idx) => (
                                            <div key={`${entry.timestamp}-${idx}`} className="flex items-center justify-between text-[11px] font-mono bg-subtle px-2 py-1 rounded">
                                                <span className="text-ink truncate">{entry.entity_key} → {entry.resolved_id}</span>
                                                <span className="text-ink-muted ml-2 shrink-0">{entry.latency_ms.toFixed(1)} ms</span>
                                            </div>
                                        ))}
                                    </div>
                                </div>
                            )}
                        </div>
                    </div>
                </>
            )}
        </div>
    )
}
