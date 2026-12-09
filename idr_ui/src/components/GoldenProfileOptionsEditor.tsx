import { ShieldCheck } from 'lucide-react'
import type { GoldenProfileOptions, IDRConfig } from '../types'

export default function GoldenProfileOptionsEditor({
    config,
    onChange,
}: {
    config: IDRConfig
    onChange: (next: IDRConfig) => void
}) {
    const current: GoldenProfileOptions = {
        emit_provenance: Boolean(config.golden_profile_options?.emit_provenance),
        emit_quality: Boolean(config.golden_profile_options?.emit_quality),
        lenses: config.golden_profile_options?.lenses || [],
    }
    const availableLenses = (config.lenses || []).map((l) => l.id).filter(Boolean)
    const enabledCount =
        (current.emit_provenance ? 1 : 0) +
        (current.emit_quality ? 1 : 0) +
        ((current.lenses || []).length > 0 ? 1 : 0)

    const update = (patch: Partial<GoldenProfileOptions>) => {
        onChange({
            ...config,
            golden_profile_options: { ...current, ...patch },
        })
    }

    const toggleLens = (lensId: string) => {
        const prev = current.lenses || []
        const next = prev.includes(lensId)
            ? prev.filter((l) => l !== lensId)
            : [...prev, lensId]
        update({ lenses: next })
    }

    return (
        <details open={enabledCount > 0} className="surface-subtle p-3.5 text-xs space-y-3">
            <summary className="cursor-pointer font-semibold text-ink flex flex-wrap items-center justify-between gap-2">
                <span className="inline-flex items-center gap-1.5">
                    <ShieldCheck className="w-3.5 h-3.5 text-accent" />
                    Golden Profile Provenance, Quality &amp; Lens Outputs
                </span>
                <span className={`font-mono ${enabledCount > 0 ? 'badge-success' : 'badge-neutral'}`}>
                    {enabledCount > 0 ? 'Enabled' : 'Opt-in · 0.0s overhead when off'}
                </span>
            </summary>

            <p className="text-ink-secondary">
                Reuse staged survivorship rows (zero extra source scans) to emit per-attribute lineage in{' '}
                <code className="font-mono text-accent">idr_out.golden_profile_provenance</code>, completeness &amp; conflict telemetry in{' '}
                <code className="font-mono text-accent">idr_out.golden_profile_quality</code>, and optional lens-scoped golden tables.
            </p>

            <div className="grid grid-cols-1 md:grid-cols-2 gap-2.5">
                <label className="flex items-start gap-2.5 p-2.5 rounded-md bg-surface border border-line cursor-pointer hover:border-line-strong">
                    <input
                        type="checkbox"
                        checked={current.emit_provenance}
                        onChange={(e) => update({ emit_provenance: e.target.checked })}
                        className="mt-0.5 rounded border-line-strong text-accent"
                    />
                    <div>
                        <span className="font-medium text-ink block">Emit attribute provenance</span>
                        <span className="text-ink-muted">
                            Records winning source ID, record key, timestamp, and conflict flags per attribute.
                        </span>
                    </div>
                </label>

                <label className="flex items-start gap-2.5 p-2.5 rounded-md bg-surface border border-line cursor-pointer hover:border-line-strong">
                    <input
                        type="checkbox"
                        checked={current.emit_quality}
                        onChange={(e) => update({ emit_quality: e.target.checked })}
                        className="mt-0.5 rounded border-line-strong text-accent"
                    />
                    <div>
                        <span className="font-medium text-ink block">Emit profile quality scores</span>
                        <span className="text-ink-muted">
                            Computes completeness score, contributing sources, and attribute conflict counts per profile.
                        </span>
                    </div>
                </label>
            </div>

            {availableLenses.length > 0 && (
                <div className="p-2.5 rounded-md bg-surface border border-line space-y-2">
                    <span className="font-medium text-ink block">
                        Lens-scoped golden profiles (<code className="font-mono text-accent">idr_out.golden_profiles_&lt;lens&gt;</code>)
                    </span>
                    <div className="flex flex-wrap gap-2">
                        {availableLenses.map((lid) => {
                            const active = (current.lenses || []).includes(lid)
                            return (
                                <label
                                    key={lid}
                                    className={`inline-flex items-center gap-1.5 px-2.5 py-1 rounded border cursor-pointer font-mono ${
                                        active
                                            ? 'border-accent bg-accent/10 text-ink'
                                            : 'border-line bg-subtle text-ink-muted hover:text-ink'
                                    }`}
                                >
                                    <input
                                        type="checkbox"
                                        checked={active}
                                        onChange={() => toggleLens(lid)}
                                        className="rounded border-line-strong text-accent"
                                    />
                                    <span>{lid}</span>
                                </label>
                            )
                        })}
                    </div>
                </div>
            )}
        </details>
    )
}
