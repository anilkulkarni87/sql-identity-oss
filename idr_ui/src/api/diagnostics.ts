/**
 * API helpers for probabilistic threshold simulation and deterministic pair diagnostics:
 * - Probabilistic threshold counterfactual slider (`/api/probabilistic/*`)
 * - Deterministic `why-not` / `why` pair debugger (`/api/explorer/diagnose-pair`)
 * Kept separate from `client.ts` to stay under the module line ratchet.
 */

export interface ProbabilisticSourceSummary {
    edge_source_id: string;
    table_fqn: string;
    edge_type: string;
    min_score: number;
    max_degree: number;
    is_probabilistic_rule: boolean;
    pairs_available: number;
}

export interface ThresholdSimulationPoint {
    min_score: number;
    max_degree: number;
    baseline_clusters: number;
    simulated_clusters: number;
    net_merges: number;
    edges_accepted: number;
    edges_degree_capped: number;
    max_cluster_size: number;
    chain_risk: 'low' | 'medium' | 'high';
}

export interface ThresholdSimulationResponse {
    edge_source_id: string | null;
    edge_type?: string;
    current_min_score?: number;
    current_max_degree?: number;
    current: ThresholdSimulationPoint;
    curve: ThresholdSimulationPoint[];
    pairs_sampled: number;
    truncated: boolean;
}

export interface PairBridgeEdge {
    left_entity_key: string;
    right_entity_key: string;
    identifier_type: string;
    match_value: string | null;
    edge_score: number;
}

export interface PairFinding {
    reason_code: string;
    detail: string;
    suggestion?: string;
    identifier_type?: string;
    active_canonicalizer?: string;
    suggested_canonicalizer?: string;
    group_size?: number;
    max_allowed?: number;
    score?: number;
    min_score?: number;
    components?: Array<{ identifier_type: string; status: string }>;
}

export interface DiagnosePairResponse {
    status: 'MERGED' | 'NOT_MERGED';
    entity_key_a: string;
    entity_key_b: string;
    resolved_id_a: string | null;
    resolved_id_b: string | null;
    primary_reason: string;
    hop_count?: number;
    summary: string;
    bridge_path: PairBridgeEdge[];
    findings: PairFinding[];
    suggested_actions: string[];
    pii_masked: boolean;
}

let _tokenProvider: () => string | undefined = () => undefined;

export function setDiagnosticsTokenGetter(getter: () => string | undefined) {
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

export async function fetchProbabilisticSources(): Promise<ProbabilisticSourceSummary[]> {
    const res = await fetch('/api/probabilistic/sources', {
        headers: authHeaders(),
    });
    if (!res.ok) throw new Error(await parseError(res, `Failed to load probabilistic sources (${res.status})`));
    const data = await res.json();
    return data.sources || [];
}

export async function simulateProbabilisticThreshold(payload: {
    edge_source_id?: string | null;
    min_score: number;
    max_degree: number;
    include_curve?: boolean;
}): Promise<ThresholdSimulationResponse> {
    const res = await fetch('/api/probabilistic/simulate', {
        method: 'POST',
        headers: authHeaders({ 'Content-Type': 'application/json' }),
        body: JSON.stringify({ include_curve: true, ...payload }),
    });
    if (!res.ok) throw new Error(await parseError(res, `Simulation failed (${res.status})`));
    return res.json();
}

export async function applyProbabilisticThreshold(payload: {
    edge_source_id: string;
    min_score: number;
    max_degree: number;
}): Promise<{ status: string; edge_source_id: string; min_score: number; max_degree: number }> {
    const res = await fetch('/api/probabilistic/apply', {
        method: 'POST',
        headers: authHeaders({ 'Content-Type': 'application/json' }),
        body: JSON.stringify(payload),
    });
    if (!res.ok) throw new Error(await parseError(res, `Failed to apply threshold (${res.status})`));
    return res.json();
}

export async function diagnoseEntityPair(
    entityKeyA: string,
    entityKeyB: string
): Promise<DiagnosePairResponse> {
    const params = new URLSearchParams({
        entity_key_a: entityKeyA.trim(),
        entity_key_b: entityKeyB.trim(),
    });
    const res = await fetch(`/api/explorer/diagnose-pair?${params.toString()}`, {
        headers: authHeaders(),
    });
    if (!res.ok) throw new Error(await parseError(res, `Diagnosis failed (${res.status})`));
    return res.json();
}
