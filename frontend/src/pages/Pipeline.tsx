import { useState } from "react";
import { useQuery, useMutation, useQueryClient } from "@tanstack/react-query";
import { api } from "../api";
import PipelineDAG, { StageStatus } from "../components/PipelineDAG";
import RunLog from "../components/RunLog";

export default function Pipeline() {
  const qc = useQueryClient();
  const { data: sources } = useQuery({ queryKey: ["sources"], queryFn: api.listSources });
  const { data: runs } = useQuery({
    queryKey: ["runs"],
    queryFn: api.listRuns,
    refetchInterval: 3000,
  });
  const [sourceId, setSourceId] = useState<number | null>(null);
  const [mode, setMode] = useState<"full" | "incremental" | "cdc">("full");
  const [selectedRun, setSelectedRun] = useState<string | null>(null);

  const trigger = useMutation({
    mutationFn: api.triggerRun,
    onSuccess: (res) => {
      if (res.length) setSelectedRun(res[0].run_id);
      qc.invalidateQueries({ queryKey: ["runs"] });
    },
  });

  const onRun = () => {
    if (!sourceId) return;
    trigger.mutate({ source_id: sourceId, tables: [], mode });
  };

  // Derive stage status
  const statuses: Record<string, StageStatus> = {};
  const activeRun = runs?.find((r) => r.run_id === selectedRun) ?? runs?.[0];
  if (activeRun) {
    const ok = activeRun.status === "success";
    const running = activeRun.status === "running";
    const failed = activeRun.status === "failed";
    const base: StageStatus = {
      status: ok ? "green" : running ? "amber" : failed ? "red" : "idle",
      lastRun: activeRun.started_at,
      rowsProcessed: activeRun.rows_written,
    };
    ["discovery", "assessment", "architecture", "extraction", "transform", "dq", "governance", "ai", "monitoring"].forEach(
      (s) => (statuses[s] = base),
    );
  }

  return (
    <div>
      <header className="mb-6">
        <h1 className="text-2xl font-bold text-ink">Pipeline</h1>
        <p className="text-sm text-ink-dim">9-stage medallion flow with live run telemetry.</p>
      </header>

      <div className="card mb-6">
        <div className="flex items-end gap-3">
          <div className="flex-1">
            <label className="text-xs text-ink-dim">Source</label>
            <select
              className="input"
              value={sourceId ?? ""}
              onChange={(e) => setSourceId(Number(e.target.value) || null)}
            >
              <option value="">— select source —</option>
              {(sources ?? []).map((s) => (
                <option key={s.id} value={s.id}>
                  {s.name} ({s.table_count ?? 0} tables)
                </option>
              ))}
            </select>
          </div>
          <div>
            <label className="text-xs text-ink-dim">Mode</label>
            <select className="input" value={mode} onChange={(e) => setMode(e.target.value as any)}>
              <option value="full">Full Load</option>
              <option value="incremental">Incremental</option>
              <option value="cdc">CDC Streaming</option>
            </select>
          </div>
          <button className="btn" onClick={onRun} disabled={!sourceId || trigger.isPending}>
            {trigger.isPending ? "Queueing…" : "Run Pipeline"}
          </button>
        </div>
      </div>

      <PipelineDAG statuses={statuses} onNodeClick={(id) => console.log("stage", id)} />

      <div className="grid grid-cols-2 gap-6 mt-6">
        <div className="card">
          <h2 className="text-lg font-semibold mb-3">Live Log</h2>
          <RunLog runId={selectedRun} />
        </div>
        <div className="card">
          <h2 className="text-lg font-semibold mb-3">Recent Runs</h2>
          <div className="space-y-1 text-xs max-h-80 overflow-auto">
            {(runs ?? []).map((r) => (
              <button
                key={r.run_id}
                onClick={() => setSelectedRun(r.run_id)}
                className={`w-full text-left px-3 py-2 rounded hover:bg-bg-elevated ${
                  selectedRun === r.run_id ? "bg-bg-elevated border border-accent/40" : ""
                }`}
              >
                <div className="flex items-center justify-between">
                  <span className="font-mono">{r.table}</span>
                  <span
                    className={`status-dot ${
                      r.status === "success"
                        ? "green"
                        : r.status === "running"
                        ? "amber"
                        : "red"
                    }`}
                  />
                </div>
                <div className="text-ink-dim">
                  {r.mode} · {r.rows_written} rows · dq={r.dq_score ?? "—"}
                </div>
              </button>
            ))}
          </div>
        </div>
      </div>
    </div>
  );
}
