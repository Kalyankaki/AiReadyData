import { useQuery } from "@tanstack/react-query";
import { api } from "../api";
import MetricCard from "../components/MetricCard";
import { LineChart, Line, XAxis, YAxis, Tooltip, ResponsiveContainer, CartesianGrid } from "recharts";

export default function Dashboard() {
  const { data: runs } = useQuery({ queryKey: ["runs"], queryFn: api.listRuns, refetchInterval: 5000 });
  const { data: sources } = useQuery({ queryKey: ["sources"], queryFn: api.listSources });
  const { data: dq } = useQuery({ queryKey: ["dq"], queryFn: api.dqMetrics });

  const activeRuns = runs?.filter((r) => r.status === "running").length ?? 0;
  const successfulRuns = runs?.filter((r) => r.status === "success").length ?? 0;
  const totalRows = runs?.reduce((acc, r) => acc + r.rows_written, 0) ?? 0;
  const avgDq = dq && dq.length ? dq.reduce((a, b) => a + b.latest_score, 0) / dq.length : 0;

  const trendData =
    dq?.flatMap((d) => d.trend.map((t) => ({ ts: t.ts, score: t.score, table: d.table }))) ?? [];

  return (
    <div>
      <header className="mb-6">
        <h1 className="text-2xl font-bold text-ink">Pipeline Health</h1>
        <p className="text-sm text-ink-dim">Overview of active runs, data quality, and throughput.</p>
      </header>

      <div className="grid grid-cols-4 gap-4 mb-8">
        <MetricCard label="Sources" value={sources?.length ?? 0} sublabel="registered" />
        <MetricCard label="Active Runs" value={activeRuns} color="warn" sublabel={`${successfulRuns} completed`} />
        <MetricCard
          label="Rows Processed"
          value={totalRows.toLocaleString()}
          sublabel="lifetime"
          color="accent"
        />
        <MetricCard label="DQ Score" value={avgDq.toFixed(1)} color="ok" sublabel="rolling 30d avg" />
      </div>

      <div className="grid grid-cols-2 gap-6">
        <div className="card">
          <h2 className="text-lg font-semibold mb-3">DQ Trend</h2>
          <div className="h-64">
            <ResponsiveContainer>
              <LineChart data={trendData}>
                <CartesianGrid stroke="#1e293b" strokeDasharray="3 3" />
                <XAxis dataKey="ts" tick={{ fill: "#94a3b8", fontSize: 11 }} hide />
                <YAxis domain={[0, 100]} tick={{ fill: "#94a3b8", fontSize: 11 }} />
                <Tooltip contentStyle={{ background: "#121828", border: "1px solid #334155" }} />
                <Line type="monotone" dataKey="score" stroke="#6ee7b7" strokeWidth={2} dot={false} />
              </LineChart>
            </ResponsiveContainer>
          </div>
        </div>

        <div className="card">
          <h2 className="text-lg font-semibold mb-3">Recent Runs</h2>
          <div className="space-y-2 max-h-64 overflow-auto">
            {(runs ?? []).slice(0, 10).map((r) => (
              <div
                key={r.run_id}
                className="flex items-center justify-between bg-bg-elevated rounded px-3 py-2 text-sm"
              >
                <div>
                  <span
                    className={`status-dot ${
                      r.status === "success"
                        ? "green"
                        : r.status === "running"
                        ? "amber"
                        : r.status === "failed"
                        ? "red"
                        : "amber"
                    }`}
                  />
                  <span className="font-mono text-xs text-ink">{r.table}</span>
                </div>
                <div className="text-xs text-ink-dim">
                  {r.rows_written.toLocaleString()} rows · {r.duration_seconds.toFixed(1)}s
                </div>
              </div>
            ))}
            {(runs ?? []).length === 0 && (
              <p className="text-xs text-ink-dim">No runs yet — trigger one from /pipeline</p>
            )}
          </div>
        </div>
      </div>
    </div>
  );
}
