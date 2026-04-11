interface Props {
  score: number | null;
  size?: number;
}

export default function AIScoreBadge({ score, size = 56 }: Props) {
  const s = Math.max(0, Math.min(100, score ?? 0));
  const r = size / 2 - 4;
  const circumference = 2 * Math.PI * r;
  const offset = circumference * (1 - s / 100);
  const color = s >= 80 ? "#6ee7b7" : s >= 60 ? "#f59e0b" : "#ef4444";
  return (
    <div className="relative inline-flex items-center justify-center" style={{ width: size, height: size }}>
      <svg width={size} height={size} className="-rotate-90">
        <circle cx={size / 2} cy={size / 2} r={r} stroke="#1e293b" strokeWidth="4" fill="transparent" />
        <circle
          cx={size / 2}
          cy={size / 2}
          r={r}
          stroke={color}
          strokeWidth="4"
          fill="transparent"
          strokeDasharray={circumference}
          strokeDashoffset={offset}
          strokeLinecap="round"
        />
      </svg>
      <span className="absolute text-sm font-semibold" style={{ color }}>
        {score === null ? "—" : s.toFixed(0)}
      </span>
    </div>
  );
}
