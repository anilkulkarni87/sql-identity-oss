/**
 * API helpers for the Real-Time ServingStore Playground (`/api/realtime/*`).
 * Kept separate from `client.ts` to respect the module line ratchet.
 */

export interface RealtimeStatusResponse {
    enabled: boolean;
    backend?: string;
    config?: Record<string, unknown>;
    entities?: number;
    identifier_keys?: number;
    provisional_events?: number;
    profiles?: number;
    last_sync_at?: string | null;
    [key: string]: unknown;
}

export interface RealtimeResolveResult {
    entity_key: string;
    resolved_id: string;
    match_status?: string;
    is_provisional?: boolean;
    matched_identifiers?: string[];
    canonicalized_identifiers?: Record<string, unknown>;
    golden_profile?: Record<string, unknown> | null;
    latency_ms?: number;
    [key: string]: unknown;
}

let _tokenProvider: () => string | undefined = () => undefined;

export function setRealtimeTokenGetter(getter: () => string | undefined) {
    _tokenProvider = getter;
}

function authHeaders(extra?: Record<string, string>): HeadersInit {
    const token = _tokenProvider();
    return {
        ...(extra || {}),
        ...(token ? { Authorization: `Bearer ${token}` } : {}),
    };
}

async function parseError(res: Response, fallback: string): Promise<string> {
    try {
        const body = await res.json();
        if (body?.detail) return String(body.detail);
    } catch {
        // ignore JSON parse failure
    }
    return fallback;
}

export async function fetchRealtimeStatus(): Promise<RealtimeStatusResponse> {
    const res = await fetch('/api/realtime/status', { headers: authHeaders() });
    if (!res.ok) throw new Error(await parseError(res, `Failed to load real-time status (${res.status})`));
    return res.json();
}

export async function resolveRealtime(payload: {
    entity_key: string;
    identifiers: Record<string, string>;
    entity_kind?: string;
    update_index: boolean;
    include_profile: boolean;
}): Promise<RealtimeResolveResult> {
    const res = await fetch('/api/realtime/resolve', {
        method: 'POST',
        headers: authHeaders({ 'Content-Type': 'application/json' }),
        body: JSON.stringify(payload),
    });
    if (!res.ok) throw new Error(await parseError(res, `Real-time resolve failed (${res.status})`));
    return res.json();
}

export async function syncRealtime(full: boolean): Promise<Record<string, unknown>> {
    const res = await fetch('/api/realtime/sync', {
        method: 'POST',
        headers: authHeaders({ 'Content-Type': 'application/json' }),
        body: JSON.stringify({ full }),
    });
    if (!res.ok) throw new Error(await parseError(res, `Real-time sync failed (${res.status})`));
    return res.json();
}

export async function flushRealtime(): Promise<Record<string, unknown>> {
    const res = await fetch('/api/realtime/flush', {
        method: 'POST',
        headers: authHeaders(),
    });
    if (!res.ok) throw new Error(await parseError(res, `Real-time flush failed (${res.status})`));
    return res.json();
}
