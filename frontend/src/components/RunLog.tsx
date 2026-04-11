import { useEffect, useRef, useState } from "react";
import { pipelineWebSocket } from "../api";

interface Props {
  runId: string | null;
}

interface LogEvent {
  ts: string;
  level: "info" | "warn" | "error";
  text: string;
}

const ansi = {
  info: "text-ink",
  warn: "text-state-warn",
  error: "text-state-err",
  ok: "text-accent",
};

export default function RunLog({ runId }: Props) {
  const [events, setEvents] = useState<LogEvent[]>([]);
  const scrollRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (!runId) return;
    setEvents([{ ts: new Date().toISOString(), level: "info", text: `subscribing to run ${runId}` }]);
    const ws = pipelineWebSocket(runId);
    ws.onmessage = (e) => {
      try {
        const data = JSON.parse(e.data);
        if (data.type === "heartbeat") return;
        const text = JSON.stringify(data);
        setEvents((prev) => [
          ...prev,
          { ts: new Date().toISOString(), level: data.stage === "error" ? "error" : "info", text },
        ]);
      } catch {
        // ignore
      }
    };
    ws.onerror = () =>
      setEvents((p) => [...p, { ts: new Date().toISOString(), level: "error", text: "ws error" }]);
    return () => ws.close();
  }, [runId]);

  useEffect(() => {
    scrollRef.current?.scrollTo({ top: scrollRef.current.scrollHeight });
  }, [events]);

  return (
    <div
      ref={scrollRef}
      className="h-80 overflow-auto bg-black/60 rounded p-3 font-mono text-xs border border-ink-faint/30"
    >
      {events.length === 0 && <p className="text-ink-faint">No run selected.</p>}
      {events.map((e, i) => (
        <div key={i} className={ansi[e.level]}>
          <span className="text-ink-faint">[{new Date(e.ts).toLocaleTimeString()}] </span>
          {e.text}
        </div>
      ))}
    </div>
  );
}
