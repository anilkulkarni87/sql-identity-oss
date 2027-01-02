/**
 * API helpers for local CSV/Parquet drag-and-drop ingest and Golden Profile exports.
 * Kept separate from `client.ts` to keep modules lean and under the repo line ratchet.
 */

export interface UploadedTableResult {
    table: string;
    schema: string;
    table_name: string;
    source_file: string;
    row_count: number;
    columns: Array<{ name: string; type: string; is_pk?: boolean }>;
    detected_identifiers: Array<{ column: string; identifier_type: string }>;
    auto_connected_duckdb?: boolean;
}

let _tokenProvider: () => string | undefined = () => undefined;

export function setIngestTokenGetter(getter: () => string | undefined) {
    _tokenProvider = getter;
}

function authHeaders(): HeadersInit {
    const token = _tokenProvider();
    return token ? { Authorization: `Bearer ${token}` } : {};
}

export async function uploadDataFile(
    file: File,
    options?: { tableName?: string; schemaName?: string }
): Promise<UploadedTableResult> {
    const form = new FormData();
    form.append('file', file);
    if (options?.tableName) form.append('table_name', options.tableName);
    form.append('schema_name', options?.schemaName || 'raw');

    const res = await fetch('/api/ingest/upload', {
        method: 'POST',
        headers: authHeaders(),
        body: form,
    });
    if (!res.ok) {
        let msg = `Upload failed (${res.status})`;
        try {
            const body = await res.json();
            if (body?.detail) msg = String(body.detail);
        } catch {
            // keep default message
        }
        throw new Error(msg);
    }
    return res.json();
}

export async function downloadGoldenExport(options?: {
    format?: 'csv' | 'parquet';
    table?: 'golden_profiles' | 'membership' | 'clusters';
    lensId?: string;
    conflictsOnly?: boolean;
}): Promise<void> {
    const params = new URLSearchParams();
    params.set('format', options?.format || 'csv');
    params.set('table', options?.table || 'golden_profiles');
    if (options?.lensId) params.set('lens_id', options.lensId);
    if (options?.conflictsOnly) params.set('conflicts_only', 'true');

    const res = await fetch(`/api/export/golden?${params.toString()}`, {
        method: 'GET',
        headers: authHeaders(),
    });
    if (!res.ok) {
        let msg = `Export failed (${res.status})`;
        try {
            const body = await res.json();
            if (body?.detail) msg = String(body.detail);
        } catch {
            // keep default message
        }
        throw new Error(msg);
    }

    const blob = await res.blob();
    const url = URL.createObjectURL(blob);
    const cd = res.headers.get('content-disposition') || '';
    const match = cd.match(/filename="?([^"]+)"?/i);
    const filename = match ? match[1] : `idr_${options?.table || 'golden_profiles'}.${options?.format || 'csv'}`;

    const a = document.createElement('a');
    a.href = url;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    a.remove();
    URL.revokeObjectURL(url);
}
