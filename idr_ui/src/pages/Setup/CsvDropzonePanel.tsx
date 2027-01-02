import { useRef, useState } from 'react';
import { Upload, FileSpreadsheet, Loader2, CheckCircle2, AlertCircle, ArrowRight } from 'lucide-react';
import { uploadDataFile, UploadedTableResult } from '../../api/ingestExport';

interface CsvDropzonePanelProps {
    onReady?: (tables: UploadedTableResult[]) => void;
}

export default function CsvDropzonePanel({ onReady }: CsvDropzonePanelProps) {
    const inputRef = useRef<HTMLInputElement | null>(null);
    const [dragOver, setDragOver] = useState(false);
    const [uploading, setUploading] = useState(false);
    const [error, setError] = useState<string | null>(null);
    const [uploaded, setUploaded] = useState<UploadedTableResult[]>([]);

    const handleFiles = async (fileList: FileList | null) => {
        if (!fileList || fileList.length === 0) return;
        setUploading(true);
        setError(null);
        const results: UploadedTableResult[] = [];
        try {
            for (const file of Array.from(fileList)) {
                const res = await uploadDataFile(file);
                results.push(res);
            }
            setUploaded((prev) => {
                const byTable = new Map(prev.map((t) => [t.table, t]));
                results.forEach((r) => byTable.set(r.table, r));
                return Array.from(byTable.values());
            });
        } catch (err: unknown) {
            setError(err instanceof Error ? err.message : String(err));
        } finally {
            setUploading(false);
            if (inputRef.current) inputRef.current.value = '';
        }
    };

    return (
        <div className="rounded-md border border-line bg-surface p-4 space-y-3">
            <div className="flex items-center justify-between gap-2">
                <div className="flex items-center gap-2 text-xs font-semibold text-ink">
                    <FileSpreadsheet className="w-3.5 h-3.5 text-accent" />
                    Quick Local Import — Drop CSV or Parquet Files
                </div>
                <span className="text-[10px] font-mono text-ink-muted">
                    Zero setup · DuckDB local
                </span>
            </div>

            <div
                onDragOver={(e) => {
                    e.preventDefault();
                    setDragOver(true);
                }}
                onDragLeave={() => setDragOver(false)}
                onDrop={(e) => {
                    e.preventDefault();
                    setDragOver(false);
                    handleFiles(e.dataTransfer.files);
                }}
                onClick={() => inputRef.current?.click()}
                role="button"
                tabIndex={0}
                onKeyDown={(e) => {
                    if (e.key === 'Enter' || e.key === ' ') {
                        e.preventDefault();
                        inputRef.current?.click();
                    }
                }}
                className={`border border-dashed rounded-md p-5 text-center cursor-pointer transition-colors ${
                    dragOver
                        ? 'border-accent bg-selected'
                        : 'border-line-strong hover:border-accent hover:bg-hover'
                }`}
            >
                <input
                    ref={inputRef}
                    type="file"
                    accept=".csv,.tsv,.parquet,.json,.ndjson,.jsonl"
                    multiple
                    className="hidden"
                    onChange={(e) => handleFiles(e.target.files)}
                />
                {uploading ? (
                    <div className="flex flex-col items-center gap-2 text-ink-secondary">
                        <Loader2 className="w-5 h-5 animate-spin text-accent" />
                        <span className="text-xs font-medium">Loading files into local DuckDB…</span>
                    </div>
                ) : (
                    <div className="flex flex-col items-center gap-1.5">
                        <Upload className="w-5 h-5 text-ink-muted" />
                        <div className="text-xs font-medium text-ink">
                            Drag &amp; drop 2+ extracts (<code className="font-mono">crm.csv</code>, <code className="font-mono">orders.csv</code>) or click to browse
                        </div>
                        <div className="text-[11px] text-ink-muted">
                            Supports CSV, TSV, Parquet, and JSONL · Auto-detects email, phone, name &amp; DOB columns
                        </div>
                    </div>
                )}
            </div>

            {error && (
                <div className="flex items-start gap-2 rounded-md border border-status-danger-border bg-status-danger-soft px-3 py-2 text-xs text-status-danger">
                    <AlertCircle className="w-3.5 h-3.5 shrink-0 mt-0.5" />
                    <span>{error}</span>
                </div>
            )}

            {uploaded.length > 0 && (
                <div className="space-y-2">
                    {uploaded.map((t) => (
                        <div
                            key={t.table}
                            className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-line bg-subtle px-3 py-2 text-xs"
                        >
                            <div className="flex items-center gap-2 min-w-0">
                                <CheckCircle2 className="w-3.5 h-3.5 text-status-success shrink-0" />
                                <span className="font-mono font-medium text-ink truncate">{t.table}</span>
                                <span className="text-ink-muted">{t.row_count.toLocaleString()} rows</span>
                            </div>
                            <div className="flex flex-wrap gap-1">
                                {t.detected_identifiers.slice(0, 4).map((id) => (
                                    <span
                                        key={`${t.table}-${id.column}`}
                                        className="px-1.5 py-0.5 rounded bg-surface border border-line text-[10px] font-mono text-ink-secondary"
                                    >
                                        {id.identifier_type}
                                    </span>
                                ))}
                            </div>
                        </div>
                    ))}
                    {onReady && (
                        <div className="flex justify-end pt-1">
                            <button
                                type="button"
                                onClick={() => onReady(uploaded)}
                                className="btn-primary text-xs py-1.5 px-3"
                            >
                                Continue to Map Sources
                                <ArrowRight className="w-3.5 h-3.5" />
                            </button>
                        </div>
                    )}
                </div>
            )}
        </div>
    );
}
