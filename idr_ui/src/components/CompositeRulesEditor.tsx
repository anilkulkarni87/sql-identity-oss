import { useState } from 'react'
import { Layers, Plus, Trash2 } from 'lucide-react'
import { CompositeComponent, MatchingRule } from '../types'

interface CompositeRulesEditorProps {
    rules: MatchingRule[]
    availableTypes: string[]
    canonicalizerOptions: string[]
    onChange: (nextRules: MatchingRule[]) => void
}

function isComposite(rule: MatchingRule): boolean {
    const rtype = (rule.type || '').toUpperCase()
    return rtype === 'COMPOSITE_EXACT' || rtype === 'COMPOSITE' || Boolean(rule.components && rule.components.length > 0)
}

export default function CompositeRulesEditor({
    rules,
    availableTypes,
    canonicalizerOptions,
    onChange,
}: CompositeRulesEditorProps) {
    const [ruleId, setRuleId] = useState('')
    const [idType, setIdType] = useState('')
    const [maxGroupSize, setMaxGroupSize] = useState('15')
    const [weight, setWeight] = useState('0.90')
    const [hashToken, setHashToken] = useState(true)
    const [components, setComponents] = useState<CompositeComponent[]>([
        { identifier_type: availableTypes[0] || '', canonicalize: 'ALPHANUMERIC_UPPER' },
        { identifier_type: availableTypes[1] || '', canonicalize: 'EXACT' },
    ])
    const [error, setError] = useState<string | null>(null)

    const compositeEntries = rules
        .map((rule, index) => ({ rule, index }))
        .filter(({ rule }) => isComposite(rule))

    const updateComp = (idx: number, patch: Partial<CompositeComponent>) => {
        setComponents((prev) => prev.map((c, i) => (i === idx ? { ...c, ...patch } : c)))
    }

    const addCompositeRule = () => {
        const cleanComps = components
            .map((c) => ({
                identifier_type: (c.identifier_type || '').trim(),
                canonicalize: (c.canonicalize || 'LOWERCASE').trim(),
            }))
            .filter((c) => c.identifier_type.length > 0)
        const distinct = new Set(cleanComps.map((c) => c.identifier_type.toUpperCase()))
        if (cleanComps.length < 2 || distinct.size < 2) {
            setError('Composite rules require at least 2 distinct identifier components.')
            return
        }
        const rawId = ruleId.trim() || `comp_${cleanComps.map((c) => c.identifier_type.toLowerCase()).join('_')}`
        const parsedWeight = weight.trim() ? parseFloat(weight) : undefined
        if (parsedWeight !== undefined && (Number.isNaN(parsedWeight) || parsedWeight <= 0 || parsedWeight > 1)) {
            setError('Weight must be between 0.01 and 1.0.')
            return
        }
        const nextRule: MatchingRule = {
            id: rawId,
            type: 'COMPOSITE_EXACT',
            ...(idType.trim() ? { identifier_type: idType.trim().toUpperCase() } : {}),
            match_keys: cleanComps.map((c) => c.identifier_type),
            components: cleanComps,
            hash_token: hashToken,
            priority: Math.max(1, rules.length + 1),
            max_group_size: Math.max(2, parseInt(maxGroupSize, 10) || 15),
            ...(parsedWeight !== undefined ? { confidence_weight: parsedWeight } : {}),
        }
        setError(null)
        onChange([...rules.filter((r) => String(r.id) !== rawId), nextRule])
        setRuleId('')
        setIdType('')
    }

    const removeRule = (targetIdx: number) => {
        onChange(rules.filter((_, i) => i !== targetIdx))
    }

    return (
        <div className="surface-panel p-4 space-y-3">
            <div>
                <h3 className="text-[13px] font-semibold text-ink flex items-center gap-1.5">
                    <Layers className="w-4 h-4 text-accent" />
                    Composite (AND) Match Rules
                </h3>
                <p className="text-xs text-ink-muted">
                    Match records only when <strong>all</strong> selected components are non-null, non-sentinel, and match together. Tokens are length-prefixed and SHA-256 hashed by default.
                </p>
            </div>

            {compositeEntries.length > 0 && (
                <div className="space-y-2">
                    {compositeEntries.map(({ rule, index }) => {
                        const comps = rule.components?.length
                            ? rule.components
                            : (rule.match_keys || []).map((k) => ({ identifier_type: k, canonicalize: rule.canonicalize || 'LOWERCASE' }))
                        return (
                            <div key={`${rule.id}-${index}`} className="flex flex-wrap items-center justify-between gap-2 p-2.5 rounded-md border border-line bg-surface">
                                <div className="flex flex-wrap items-center gap-2 text-xs">
                                    <span className="font-mono font-semibold text-ink">{String(rule.id)}</span>
                                    <span className="badge-accent font-mono">COMPOSITE_EXACT</span>
                                    <span className="text-ink-secondary font-mono">
                                        {comps.map((c) => `${c.identifier_type} (${c.canonicalize || 'LOWERCASE'})`).join(' AND ')}
                                    </span>
                                    {rule.confidence_weight != null && (
                                        <span className="badge-neutral font-mono">w={rule.confidence_weight}</span>
                                    )}
                                    <span className="badge-neutral font-mono">max={rule.max_group_size ?? 10000}</span>
                                    {rule.hash_token === false && (
                                        <span className="badge-warning font-mono">unhashed</span>
                                    )}
                                </div>
                                <button
                                    type="button"
                                    onClick={() => removeRule(index)}
                                    aria-label={`Delete composite rule ${rule.id}`}
                                    className="text-ink-muted hover:text-status-danger p-1"
                                >
                                    <Trash2 className="w-3.5 h-3.5" />
                                </button>
                            </div>
                        )
                    })}
                </div>
            )}

            <div className="space-y-2 pt-2 border-t border-line">
                <div className="grid grid-cols-1 sm:grid-cols-4 gap-2">
                    <input
                        type="text"
                        value={ruleId}
                        onChange={(e) => setRuleId(e.target.value)}
                        placeholder="Rule ID (e.g. name_dob)"
                        className="input-field font-mono text-xs"
                    />
                    <input
                        type="text"
                        value={idType}
                        onChange={(e) => setIdType(e.target.value)}
                        placeholder="Edge type (optional, COMP_...)"
                        className="input-field font-mono text-xs"
                    />
                    <input
                        type="number"
                        step="0.05"
                        min="0.05"
                        max="1.0"
                        value={weight}
                        onChange={(e) => setWeight(e.target.value)}
                        placeholder="Weight (0.05-1.0)"
                        className="input-field font-mono text-xs"
                    />
                    <input
                        type="number"
                        min="2"
                        value={maxGroupSize}
                        onChange={(e) => setMaxGroupSize(e.target.value)}
                        placeholder="Max group size"
                        className="input-field font-mono text-xs"
                    />
                </div>

                <div className="space-y-1.5">
                    {components.map((comp, idx) => (
                        <div key={idx} className="flex flex-wrap items-center gap-2">
                            <span className="text-[11px] font-mono text-ink-muted w-8">{idx === 0 ? 'IF' : 'AND'}</span>
                            <input
                                type="text"
                                list="composite-id-types"
                                value={comp.identifier_type}
                                onChange={(e) => updateComp(idx, { identifier_type: e.target.value })}
                                placeholder="Identifier type (e.g. FIRST_NAME)"
                                className="input-field flex-1 font-mono text-xs py-1"
                            />
                            <select
                                value={comp.canonicalize || 'LOWERCASE'}
                                onChange={(e) => updateComp(idx, { canonicalize: e.target.value })}
                                className="input-field w-44 font-mono text-xs py-1"
                            >
                                {canonicalizerOptions.map((c) => (
                                    <option key={c} value={c}>{c}</option>
                                ))}
                            </select>
                            {components.length > 2 && (
                                <button
                                    type="button"
                                    onClick={() => setComponents((prev) => prev.filter((_, i) => i !== idx))}
                                    className="text-ink-muted hover:text-status-danger p-1"
                                >
                                    <Trash2 className="w-3.5 h-3.5" />
                                </button>
                            )}
                        </div>
                    ))}
                    <datalist id="composite-id-types">
                        {availableTypes.map((t) => <option key={t} value={t} />)}
                    </datalist>
                </div>

                <div className="flex flex-wrap items-center justify-between gap-2 pt-1">
                    <div className="flex items-center gap-4">
                        <button
                            type="button"
                            onClick={() => setComponents((prev) => [...prev, { identifier_type: '', canonicalize: 'LOWERCASE' }])}
                            className="btn-secondary text-xs py-1 px-2.5 inline-flex items-center gap-1"
                        >
                            <Plus className="w-3 h-3" /> Add Component
                        </button>
                        <label className="flex items-center gap-1.5 text-xs text-ink-secondary cursor-pointer">
                            <input
                                type="checkbox"
                                checked={hashToken}
                                onChange={(e) => setHashToken(e.target.checked)}
                                className="rounded border-line-strong text-accent"
                            />
                            Hash composite token (SHA-256)
                        </label>
                    </div>
                    <button
                        type="button"
                        onClick={addCompositeRule}
                        className="btn-primary text-xs py-1.5 px-3 inline-flex items-center gap-1"
                    >
                        <Plus className="w-3.5 h-3.5" /> Add Composite Rule
                    </button>
                </div>
                {error && <p className="text-xs text-status-danger">{error}</p>}
            </div>
        </div>
    )
}
