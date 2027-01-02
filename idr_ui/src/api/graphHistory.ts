/**
 * API helpers for Git-for-Identity-Graph commits, diff, and rollback (`/api/runs/*`).
 * Kept separate from `client.ts` to respect the module line ratchet.
 */

export interface GraphCommit {
    run_id: string;
    entity_count: number;
    cluster_count: number;
    recorded_at: string | null;
    run_mode: string | null;
    status: string | null;
    config_hash: string | null;
    started_at: string | null;
    is_current: boolean;
}

export interface GraphDiffChange {
    entity_key: string;
    old_resolved_id: string | null;
    new_resolved_id: string | null;
    change_type: 'ADDED' | 'REMOVED' | 'MOVED';
}

export interface GraphDiffResponse {
    run_a: string;
    run_b: string;
    entities_a: number;
    entities_b: number;
    clusters_a: number;
    clusters_b: number;
    cluster_delta: number;
    entities_added: number;
    entities_removed: number;
    entities_moved: number;
    moved_pct: number;
    merges_count: number;
    splits_count: number;
    sample_changes: GraphDiffChange[];
}

export interface RollbackResponse {
    status: 'DRY_RUN' | 'SUCCESS';
    target_run_id: string;
    rollback_run_id?: string;
    entities_restored?: number;
    clusters_restored?: number;
    restored_config_hash?: string | null;
    diff: GraphDiffResponse;
}

let _tokenProvider: () => string | undefined = () => undefined;

export function setGraphHistoryTokenGetter(getter: () => string | undefined) {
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

export async function fetchGraphCommits(limit = 20): Promise<GraphCommit[]> {
    const res = await fetch(`/api/runs/commits?limit=${limit}`, { headers: authHeaders() });
    if (!res.ok) throw new Error(await parseError(res, `Failed to load graph commits (${res.status})`));
    const data = await res.json();
    return data.commits || [];
}

export async function fetchGraphDiff(params?: {
    run_a?: string;
    run_b?: string;
    limit?: number;
}): Promise<GraphDiffResponse> {
    const qs = new URLSearchParams();
    if (params?.run_a) qs.set('run_a', params.run_a);
    if (params?.run_b) qs.set('run_b', params.run_b);
    if (params?.limit) qs.set('limit', String(params.limit));
    const res = await fetch(`/api/runs/diff?${qs.toString()}`, { headers: authHeaders() });
    if (!res.ok) throw new Error(await parseError(res, `Diff failed (${res.status})`));
    return res.json();
}

export async function rollbackGraphRun(
    runId: string,
    payload: { dry_run: boolean; restore_config?: boolean }
): Promise<RollbackResponse> {
    const res = await fetch(`/api/runs/${encodeURIComponent(runId)}/rollback`, {
        method: 'POST',
        headers: authHeaders({ 'Content-Type': 'application/json' }),
        body: JSON.stringify(payload),
    });
    if (!res.ok) throw new Error(await parseError(res, `Rollback failed (${res.status})`));
    return res.json();
}
