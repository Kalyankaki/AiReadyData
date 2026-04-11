export interface SourceRead {
  id: number;
  name: string;
  source_type: string;
  created_at: string | null;
  last_discovery: string | null;
  ai_readiness_score: number | null;
  table_count: number | null;
  status: string;
}

export interface RunRead {
  run_id: string;
  source_name?: string;
  table?: string;
  mode: string;
  status: string;
  started_at?: string;
  ended_at?: string;
  rows_read: number;
  rows_written: number;
  duration_seconds: number;
  dq_score?: number;
  error?: string;
}

export interface DQMetricSummary {
  table: string;
  avg_score: number;
  latest_score: number;
  runs: number;
  trend: { ts: string; score: number }[];
}

export interface QuarantineRead {
  id: number;
  source_table: string;
  record_json: string;
  failed_rules: string[];
  failure_timestamp: string;
}

export interface LineageGraph {
  nodes: { id: string; label: string; layer: string }[];
  edges: { source: string; target: string; transform: string }[];
}

export interface ROIResponse {
  manual_hours_baseline: number;
  automated_hours_actual: number;
  hours_saved: number;
  dollar_savings: number;
  pct_reduction: number;
  tables_processed: number;
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`/api${path}`, {
    headers: { "Content-Type": "application/json" },
    ...init,
  });
  if (!res.ok) throw new Error(`${res.status} ${res.statusText}`);
  return res.json() as Promise<T>;
}

export const api = {
  listSources: () => request<SourceRead[]>("/sources"),
  createSource: (payload: {
    name: string;
    source_type: string;
    connection_kwargs: Record<string, unknown>;
  }) =>
    request<SourceRead>("/sources", {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  getManifest: (id: number) => request<any>(`/sources/${id}/manifest`),
  listRuns: () => request<RunRead[]>("/pipelines/runs"),
  getRun: (id: string) => request<RunRead>(`/pipelines/runs/${id}`),
  triggerRun: (payload: { source_id: number; tables: string[]; mode: string }) =>
    request<RunRead[]>("/pipelines/run", {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  dqMetrics: () => request<DQMetricSummary[]>("/dq/metrics"),
  dqQuarantine: (table?: string) =>
    request<QuarantineRead[]>(`/dq/quarantine${table ? `?table=${table}` : ""}`),
  lineage: (table: string) => request<LineageGraph>(`/lineage/${table}`),
  roi: (params: { scale_factor: number }) =>
    request<ROIResponse>(`/roi?scale_factor=${params.scale_factor}`),
};

export function pipelineWebSocket(runId: string): WebSocket {
  const proto = window.location.protocol === "https:" ? "wss" : "ws";
  return new WebSocket(`${proto}://${window.location.host}/ws/pipeline/${runId}`);
}
