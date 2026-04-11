import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { api } from "../api";
import { LineChart, Line, XAxis, YAxis, Tooltip, ResponsiveContainer, CartesianGrid } from "recharts";

export default function Quality() {
  const [filter, setFilter] = useState("");
  const { data: metrics } = useQuery({
    queryKey: ["dq-metrics"],
    queryFn: api.dqMetrics,
    refetchInterval: 10000,
  });
  const { data: quarantine } = useQuery({
    queryKey: ["dq-q"],
    queryFn: () => api.dqQuarantine(),
    refetchInterval: 10000,
  });

  const filtered = (quarantine ?? []).filter((q) =>
    filter ? q.source_table.includes(filter) || q.record_json.includes(filter) : true,
  );

  // Aggregate rule-type breakdown if available
  const ruleTypes: Record<string, number> = {};
  (metrics ?? []).forEach((m) =>
    m.trend.forEach((t) => {
      ruleTypes["pass"] = (ruleTypes["pass"] || 0) + (t.score >= 95 ? 1 : 0);
      ruleTypes["warn"] = (ruleTypes["warn"] || 0) + (t.score >= 80 && t.score < 95 ? 1 : 0);
      ruleTypes["fail"] = (ruleTypes["fail"] || 0) + (t.score < 80 ? 1 : 0);
    }),
  );

  return (
    <div>
      <header className="mb-6">
        <h1 className="text-2xl font-bold text-ink">Data Quality</h1>
        <p className="text-sm text-ink-dim">Pass rates, quarantine records, and rule breakdown.</p>
      </header>

      <div className="grid grid-cols-2 gap-6 mb-6">
        <div className="card">
          <h2 className="text-lg font-semibold mb-3">Pass Rate Trend</h2>
          <div className="h-64">
            <ResponsiveContainer>
              <LineChart data={(metrics ?? []).flatMap((m) => m.trend.map((t) => ({ ...t, table: m.table })))}>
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
          <h2 className="text-lg font-semibold mb-3">Per-Table Scores</h2>
          <div className="space-y-2 text-sm">
            {(metrics ?? []).map((m) => (
              <div key={m.table} className="flex items-center justify-between bg-bg-elevated rounded px-3 py-2">
                <span className="font-mono text-ink">{m.table}</span>
                <div className="flex items-center gap-3">
                  <span className="text-xs text-ink-dim">{m.runs} runs</span>
                  <span
                    className={`font-semibold ${
                      m.latest_score >= 95 ? "text-state-ok" : m.latest_score >= 80 ? "text-state-warn" : "text-state-err"
                    }`}
                  >
                    {m.latest_score.toFixed(1)}
                  </span>
                </div>
              </div>
            ))}
            {(metrics ?? []).length === 0 && <p className="text-ink-dim text-xs">No metrics yet.</p>}
          </div>
        </div>
      </div>

      <div className="card">
        <div className="flex items-center justify-between mb-3">
          <h2 className="text-lg font-semibold">Quarantine</h2>
          <input
            className="input max-w-xs"
            placeholder="filter by table or content…"
            value={filter}
            onChange={(e) => setFilter(e.target.value)}
          />
        </div>
        <table className="w-full text-xs">
          <thead>
            <tr className="text-ink-dim border-b border-ink-faint/30">
              <th className="text-left py-2">Table</th>
              <th className="text-left py-2">Failed Rules</th>
              <th className="text-left py-2">Timestamp</th>
              <th className="text-left py-2">Record</th>
            </tr>
          </thead>
          <tbody>
            {filtered.slice(0, 50).map((q) => (
              <tr key={q.id} className="border-b border-bg-elevated">
                <td className="py-2 font-mono">{q.source_table}</td>
                <td className="py-2">
                  {q.failed_rules.map((r) => (
                    <span key={r} className="inline-block mr-1 px-1.5 py-0.5 text-[10px] rounded bg-state-err/20 text-state-err">
                      {r}
                    </span>
                  ))}
                </td>
                <td className="py-2 text-ink-dim">{new Date(q.failure_timestamp).toLocaleString()}</td>
                <td className="py-2 font-mono text-[10px] text-ink-dim max-w-md truncate">{q.record_json}</td>
              </tr>
            ))}
            {filtered.length === 0 && (
              <tr>
                <td colSpan={4} className="py-4 text-center text-ink-dim">
                  No quarantine records.
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
}
