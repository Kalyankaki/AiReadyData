import { useState } from "react";
import { useQuery, useMutation, useQueryClient } from "@tanstack/react-query";
import { api } from "../api";
import AIScoreBadge from "../components/AIScoreBadge";
import SchemaExplorer from "../components/SchemaExplorer";

export default function Sources() {
  const qc = useQueryClient();
  const { data: sources } = useQuery({
    queryKey: ["sources"],
    queryFn: api.listSources,
    refetchInterval: 5000,
  });
  const [showForm, setShowForm] = useState(false);
  const [selectedId, setSelectedId] = useState<number | null>(null);

  const create = useMutation({
    mutationFn: api.createSource,
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ["sources"] });
      setShowForm(false);
    },
  });

  const { data: manifest } = useQuery({
    queryKey: ["manifest", selectedId],
    queryFn: () => api.getManifest(selectedId!),
    enabled: selectedId !== null,
  });

  const onSubmit = (e: React.FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    const form = new FormData(e.currentTarget);
    const connection_kwargs: Record<string, unknown> = {};
    const raw = String(form.get("connection_kwargs") || "");
    raw.split("\n").forEach((line) => {
      const [k, ...rest] = line.split("=");
      if (k && rest.length) connection_kwargs[k.trim()] = rest.join("=").trim();
    });
    create.mutate({
      name: String(form.get("name")),
      source_type: String(form.get("source_type")),
      connection_kwargs,
    });
  };

  return (
    <div>
      <header className="flex items-center justify-between mb-6">
        <div>
          <h1 className="text-2xl font-bold text-ink">Sources</h1>
          <p className="text-sm text-ink-dim">Oracle, PostgreSQL, and local SQLite sources.</p>
        </div>
        <button className="btn" onClick={() => setShowForm((v) => !v)}>
          + Add Source
        </button>
      </header>

      {showForm && (
        <form className="card mb-6 space-y-3" onSubmit={onSubmit}>
          <div className="grid grid-cols-2 gap-3">
            <div>
              <label className="text-xs text-ink-dim">Name</label>
              <input name="name" required className="input" placeholder="prod_erp" />
            </div>
            <div>
              <label className="text-xs text-ink-dim">Type</label>
              <select name="source_type" required className="input">
                <option value="postgres">PostgreSQL</option>
                <option value="oracle">Oracle</option>
                <option value="sqlite">SQLite</option>
              </select>
            </div>
          </div>
          <div>
            <label className="text-xs text-ink-dim">Connection kwargs (one per line, key=value)</label>
            <textarea
              name="connection_kwargs"
              className="input h-24 font-mono text-xs"
              defaultValue={"database=data/sample_source.sqlite"}
            />
          </div>
          <button type="submit" className="btn" disabled={create.isPending}>
            {create.isPending ? "Testing…" : "Test & Register"}
          </button>
          {create.isError && <p className="text-state-err text-xs">{String(create.error)}</p>}
        </form>
      )}

      <div className="grid grid-cols-3 gap-4 mb-6">
        {(sources ?? []).map((s) => (
          <button
            key={s.id}
            onClick={() => setSelectedId(s.id)}
            className={`card text-left hover:border-accent transition ${
              selectedId === s.id ? "border-accent" : ""
            }`}
          >
            <div className="flex items-start justify-between mb-3">
              <div>
                <h3 className="font-semibold text-ink">{s.name}</h3>
                <p className="text-xs text-ink-dim uppercase">{s.source_type}</p>
              </div>
              <AIScoreBadge score={s.ai_readiness_score} />
            </div>
            <div className="flex items-center text-xs text-ink-dim">
              <span
                className={`status-dot ${
                  s.status === "ready" ? "green" : s.status === "error" ? "red" : "amber"
                }`}
              />
              {s.table_count ?? 0} tables · {s.status}
            </div>
          </button>
        ))}
      </div>

      {manifest && (
        <div className="card">
          <h2 className="text-lg font-semibold mb-4">Schema Explorer — {manifest.source_name}</h2>
          <SchemaExplorer tables={manifest.tables ?? []} />
        </div>
      )}
    </div>
  );
}
