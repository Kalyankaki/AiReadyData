import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { BarChart, Bar, XAxis, YAxis, CartesianGrid, Tooltip, ResponsiveContainer } from "recharts";
import { api } from "../api";

export default function ROI() {
  const [scale, setScale] = useState(1);
  const { data } = useQuery({
    queryKey: ["roi", scale],
    queryFn: () => api.roi({ scale_factor: scale }),
  });

  const chartData = data
    ? [
        { name: "Manual", hours: data.manual_hours_baseline },
        { name: "Automated", hours: data.automated_hours_actual },
      ]
    : [];

  return (
    <div>
      <header className="mb-6">
        <h1 className="text-2xl font-bold text-ink">ROI</h1>
        <p className="text-sm text-ink-dim">Live savings based on actual pipeline run duration.</p>
      </header>

      <div className="card mb-6">
        <label className="block text-xs text-ink-dim mb-2">
          Scale Factor: <span className="text-accent font-semibold">{scale}×</span>
        </label>
        <input
          type="range"
          min={1}
          max={20}
          value={scale}
          onChange={(e) => setScale(Number(e.target.value))}
          className="w-full accent-accent"
        />
      </div>

      {data && (
        <>
          <div className="grid grid-cols-4 gap-4 mb-6">
            <div className="card">
              <p className="text-xs uppercase text-ink-dim">Tables</p>
              <p className="text-3xl font-bold text-accent mt-1">{data.tables_processed}</p>
            </div>
            <div className="card">
              <p className="text-xs uppercase text-ink-dim">Manual Hours</p>
              <p className="text-3xl font-bold text-ink mt-1">{data.manual_hours_baseline.toLocaleString()}</p>
            </div>
            <div className="card">
              <p className="text-xs uppercase text-ink-dim">Automated Hours</p>
              <p className="text-3xl font-bold text-accent mt-1">{data.automated_hours_actual.toFixed(2)}</p>
            </div>
            <div className="card">
              <p className="text-xs uppercase text-ink-dim">Dollar Savings</p>
              <p className="text-3xl font-bold text-state-ok mt-1">
                ${data.dollar_savings.toLocaleString()}
              </p>
              <p className="text-xs text-ink-dim mt-1">{data.pct_reduction.toFixed(1)}% reduction</p>
            </div>
          </div>

          <div className="card">
            <h2 className="text-lg font-semibold mb-3">Manual vs Automated</h2>
            <div className="h-80">
              <ResponsiveContainer>
                <BarChart data={chartData}>
                  <CartesianGrid stroke="#1e293b" strokeDasharray="3 3" />
                  <XAxis dataKey="name" tick={{ fill: "#94a3b8" }} />
                  <YAxis tick={{ fill: "#94a3b8" }} />
                  <Tooltip contentStyle={{ background: "#121828", border: "1px solid #334155" }} />
                  <Bar dataKey="hours" fill="#6ee7b7" />
                </BarChart>
              </ResponsiveContainer>
            </div>
          </div>
        </>
      )}
    </div>
  );
}
