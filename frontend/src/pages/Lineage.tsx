import { useState, useMemo } from "react";
import { useQuery } from "@tanstack/react-query";
import ReactFlow, { Background, Controls, MarkerType, Node, Edge } from "reactflow";
import "reactflow/dist/style.css";
import { api } from "../api";

export default function Lineage() {
  const [table, setTable] = useState("customers");
  const { data } = useQuery({
    queryKey: ["lineage", table],
    queryFn: () => api.lineage(table),
  });

  const { nodes, edges } = useMemo(() => {
    if (!data) return { nodes: [], edges: [] };
    const rfNodes: Node[] = data.nodes.map((n, i) => ({
      id: n.id,
      position: { x: i * 220 + 20, y: 100 },
      data: { label: n.label },
      style: {
        background: "#171e32",
        border: `1px solid ${
          n.layer === "bronze"
            ? "#cd7f32"
            : n.layer === "silver"
            ? "#94a3b8"
            : n.layer === "gold"
            ? "#fbbf24"
            : "#6ee7b7"
        }`,
        borderRadius: 8,
        color: "#e2e8f0",
      },
    }));
    const rfEdges: Edge[] = data.edges
      .filter((e) => !e.source.startsWith("col."))
      .map((e, i) => ({
        id: `${e.source}-${e.target}-${i}`,
        source: e.source,
        target: e.target,
        label: e.transform,
        animated: true,
        labelStyle: { fill: "#6ee7b7", fontSize: 10 },
        markerEnd: { type: MarkerType.ArrowClosed, color: "#2dd4bf" },
        style: { stroke: "#2dd4bf" },
      }));
    return { nodes: rfNodes, edges: rfEdges };
  }, [data]);

  const columnEdges = (data?.edges ?? []).filter((e) => e.source.startsWith("col."));

  return (
    <div>
      <header className="flex items-center justify-between mb-6">
        <div>
          <h1 className="text-2xl font-bold text-ink">Lineage</h1>
          <p className="text-sm text-ink-dim">Column-level lineage from source to platinum.</p>
        </div>
        <input
          className="input max-w-xs"
          value={table}
          onChange={(e) => setTable(e.target.value)}
          placeholder="table name"
        />
      </header>

      <div className="card mb-6">
        <div style={{ height: 360 }} className="rounded border border-ink-faint/30">
          <ReactFlow nodes={nodes} edges={edges} fitView>
            <Background color="#1e293b" gap={16} />
            <Controls showInteractive={false} />
          </ReactFlow>
        </div>
      </div>

      <div className="card">
        <h2 className="text-lg font-semibold mb-3">Column Mapping</h2>
        <table className="w-full text-xs">
          <thead>
            <tr className="text-ink-dim border-b border-ink-faint/30">
              <th className="text-left py-2">Source</th>
              <th className="text-left py-2">Transform</th>
              <th className="text-left py-2">Target</th>
            </tr>
          </thead>
          <tbody>
            {columnEdges.map((e, i) => (
              <tr key={i} className="border-b border-bg-elevated">
                <td className="py-1.5 font-mono text-ink">{e.source}</td>
                <td className="py-1.5 text-ink-dim">{e.transform}</td>
                <td className="py-1.5 font-mono text-accent">{e.target}</td>
              </tr>
            ))}
            {columnEdges.length === 0 && (
              <tr>
                <td colSpan={3} className="py-3 text-center text-ink-dim">
                  No column-level lineage for this table yet.
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
}
