import { useState } from "react";

interface Column {
  name: string;
  data_type: string;
  pii?: { category: string };
}

interface Table {
  name: string;
  row_count: number;
  columns: Column[];
  ai_readiness_score: number;
}

interface Props {
  tables: Table[];
}

export default function SchemaExplorer({ tables }: Props) {
  const [expanded, setExpanded] = useState<Set<string>>(new Set());

  const toggle = (name: string) => {
    const n = new Set(expanded);
    n.has(name) ? n.delete(name) : n.add(name);
    setExpanded(n);
  };

  return (
    <div className="space-y-1 text-sm">
      {tables.map((t) => (
        <div key={t.name} className="bg-bg-elevated rounded">
          <button
            className="w-full flex items-center justify-between px-3 py-2 hover:bg-bg-card"
            onClick={() => toggle(t.name)}
          >
            <span className="font-mono text-ink">
              {expanded.has(t.name) ? "▾" : "▸"} {t.name}
            </span>
            <span className="text-xs text-ink-dim">
              {t.row_count.toLocaleString()} rows · score {t.ai_readiness_score}
            </span>
          </button>
          {expanded.has(t.name) && (
            <div className="pl-6 pr-3 pb-2 space-y-0.5">
              {t.columns.map((c) => (
                <div key={c.name} className="flex items-center justify-between text-xs">
                  <span className="text-ink-dim font-mono">
                    {c.name} <span className="text-ink-faint">· {c.data_type}</span>
                  </span>
                  {c.pii && (
                    <span className="px-1.5 py-0.5 text-[10px] rounded bg-state-warn/20 text-state-warn font-semibold">
                      PII:{c.pii.category}
                    </span>
                  )}
                </div>
              ))}
            </div>
          )}
        </div>
      ))}
    </div>
  );
}
