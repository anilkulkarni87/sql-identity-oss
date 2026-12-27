import { Trash2 } from 'lucide-react'
import { TableColumn } from '../types'
import { CustomSelect } from './CustomSelect'

interface SoftDeleteConfigProps {
    deletedColumn?: string
    isDeletedExpr?: string
    columns: TableColumn[]
    onChange: (patch: { deleted_column?: string; is_deleted_expr?: string }) => void
}

export default function SoftDeleteConfig({
    deletedColumn,
    isDeletedExpr,
    columns,
    onChange,
}: SoftDeleteConfigProps) {
    const mode = isDeletedExpr ? 'expr' : 'col'
    return (
        <div className="space-y-1.5">
            <label className="flex items-center justify-between gap-1.5 text-xs font-medium text-ink-secondary">
                <span className="inline-flex items-center gap-1.5">
                    <Trash2 className="w-3.5 h-3.5 text-status-warning" /> CDC / Soft-Delete Tombstone
                </span>
                <button
                    type="button"
                    onClick={() =>
                        onChange(
                            mode === 'col'
                                ? { deleted_column: '', is_deleted_expr: "op = 'd'" }
                                : { deleted_column: '', is_deleted_expr: '' }
                        )
                    }
                    className="text-[11px] font-mono text-accent hover:underline"
                >
                    {mode === 'col' ? 'Use SQL expr' : 'Use boolean col'}
                </button>
            </label>
            {mode === 'col' ? (
                <CustomSelect
                    value={deletedColumn || ''}
                    onChange={(val) => onChange({ deleted_column: val, is_deleted_expr: '' })}
                    options={[
                        { value: '', label: '(None — no soft deletes)' },
                        ...columns.map((c) => ({ value: c.name, label: `${c.name} (${c.type})` })),
                    ]}
                    className="w-full"
                    buttonClassName="text-xs py-1.5"
                    menuClassName="left-0 right-0"
                />
            ) : (
                <input
                    type="text"
                    value={isDeletedExpr || ''}
                    onChange={(e) => onChange({ deleted_column: '', is_deleted_expr: e.target.value })}
                    placeholder="e.g. op = 'd' OR deleted_at IS NOT NULL"
                    className="input-field font-mono text-xs py-1.5"
                />
            )}
        </div>
    )
}
