interface MetricCardProps {
  label: string;
  value: string | number;
  trend?: number;
  sublabel?: string;
  color?: "accent" | "ok" | "warn" | "err";
}

const colorMap = {
  accent: "text-accent",
  ok: "text-state-ok",
  warn: "text-state-warn",
  err: "text-state-err",
};

export default function MetricCard({
  label,
  value,
  trend,
  sublabel,
  color = "accent",
}: MetricCardProps) {
  return (
    <div className="card">
      <p className="text-xs uppercase tracking-wider text-ink-dim">{label}</p>
      <p className={`mt-2 text-3xl font-bold ${colorMap[color]}`}>{value}</p>
      {sublabel && <p className="mt-1 text-xs text-ink-dim">{sublabel}</p>}
      {trend !== undefined && (
        <div
          className={`mt-2 text-xs font-medium ${
            trend >= 0 ? "text-state-ok" : "text-state-err"
          }`}
        >
          {trend >= 0 ? "▲" : "▼"} {Math.abs(trend).toFixed(1)}%
        </div>
      )}
    </div>
  );
}
