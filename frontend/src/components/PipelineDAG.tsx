import { useMemo } from "react";
import ReactFlow, { Background, Controls, MarkerType, Node, Edge } from "reactflow";
import "reactflow/dist/style.css";

const STAGES = [
  { id: "discovery", label: "Discovery" },
  { id: "assessment", label: "Assessment" },
  { id: "architecture", label: "Architecture" },
  { id: "extraction", label: "Extraction" },
  { id: "transform", label: "Transform" },
  { id: "dq", label: "Data Quality" },
  { id: "governance", label: "Governance" },
  { id: "ai", label: "AI Optimization" },
  { id: "monitoring", label: "Monitoring" },
];

export interface StageStatus {
  status: "green" | "amber" | "red" | "idle";
  lastRun?: string;
  rowsProcessed?: number;
}

interface Props {
  statuses?: Record<string, StageStatus>;
  onNodeClick?: (id: string) => void;
}

export default function PipelineDAG({ statuses = {}, onNodeClick }: Props) {
  const { nodes, edges } = useMemo(() => {
    const nodes: Node[] = STAGES.map((s, i) => {
      const st = statuses[s.id]?.status ?? "idle";
      const dotColor =
        st === "green" ? "#22c55e" : st === "amber" ? "#f59e0b" : st === "red" ? "#ef4444" : "#475569";
      return {
        id: s.id,
        position: { x: (i % 3) * 260 + 20, y: Math.floor(i / 3) * 140 + 20 },
        data: {
          label: (
            <div className="p-3 text-left">
              <div className="flex items-center">
                <span
                  className="inline-block w-2 h-2 rounded-full mr-2"
                  style={{ backgroundColor: dotColor, boxShadow: `0 0 8px ${dotColor}80` }}
                />
                <span className="text-sm font-semibold text-ink">{s.label}</span>
              </div>
              {statuses[s.id]?.lastRun && (
                <div className="text-[10px] text-ink-dim mt-1">
                  {new Date(statuses[s.id]!.lastRun!).toLocaleTimeString()}
                </div>
              )}
              {statuses[s.id]?.rowsProcessed !== undefined && (
                <div className="text-[10px] text-ink-dim">
                  {statuses[s.id]!.rowsProcessed!.toLocaleString()} rows
                </div>
              )}
            </div>
          ),
        },
        style: {
          background: "#171e32",
          border: "1px solid #334155",
          borderRadius: "8px",
          width: 200,
        },
      };
    });
    const edges: Edge[] = STAGES.slice(0, -1).map((s, i) => ({
      id: `${s.id}-${STAGES[i + 1].id}`,
      source: s.id,
      target: STAGES[i + 1].id,
      animated: true,
      markerEnd: { type: MarkerType.ArrowClosed, color: "#2dd4bf" },
      style: { stroke: "#2dd4bf" },
    }));
    return { nodes, edges };
  }, [statuses]);

  return (
    <div style={{ height: 520 }} className="rounded-lg border border-ink-faint/30 bg-bg-elevated">
      <ReactFlow
        nodes={nodes}
        edges={edges}
        onNodeClick={(_, node) => onNodeClick?.(node.id)}
        fitView
      >
        <Background color="#1e293b" gap={16} />
        <Controls showInteractive={false} />
      </ReactFlow>
    </div>
  );
}
