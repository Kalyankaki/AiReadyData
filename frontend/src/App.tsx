import { NavLink, Routes, Route, Navigate } from "react-router-dom";
import Dashboard from "./pages/Dashboard";
import Sources from "./pages/Sources";
import Pipeline from "./pages/Pipeline";
import Quality from "./pages/Quality";
import Lineage from "./pages/Lineage";
import ROI from "./pages/ROI";

const navItems = [
  { to: "/dashboard", label: "Dashboard" },
  { to: "/sources", label: "Sources" },
  { to: "/pipeline", label: "Pipeline" },
  { to: "/quality", label: "Quality" },
  { to: "/lineage", label: "Lineage" },
  { to: "/roi", label: "ROI" },
];

export default function App() {
  return (
    <div className="min-h-screen grid grid-cols-[220px_1fr]">
      {/* Sidebar */}
      <aside className="bg-bg-elevated border-r border-ink-faint/30 flex flex-col">
        <div className="p-5 border-b border-ink-faint/30">
          <div className="flex items-center gap-2">
            <div className="w-8 h-8 rounded bg-gradient-to-br from-accent to-accent-dim flex items-center justify-center text-bg font-bold">
              A
            </div>
            <div>
              <h1 className="text-lg font-bold text-ink">AIReadyData</h1>
              <p className="text-xs text-ink-dim">Control Plane</p>
            </div>
          </div>
        </div>
        <nav className="flex-1 py-4">
          {navItems.map((item) => (
            <NavLink
              key={item.to}
              to={item.to}
              className={({ isActive }) =>
                `block px-5 py-2.5 text-sm font-medium transition-colors ${
                  isActive
                    ? "bg-accent/10 text-accent border-l-2 border-accent"
                    : "text-ink-dim hover:text-ink hover:bg-bg-card"
                }`
              }
            >
              {item.label}
            </NavLink>
          ))}
        </nav>
        <div className="p-4 text-xs text-ink-faint border-t border-ink-faint/30">
          Oracle / Postgres → Fabric OneLake
        </div>
      </aside>

      {/* Content */}
      <main className="p-8 overflow-auto">
        <Routes>
          <Route path="/" element={<Navigate to="/dashboard" replace />} />
          <Route path="/dashboard" element={<Dashboard />} />
          <Route path="/sources" element={<Sources />} />
          <Route path="/pipeline" element={<Pipeline />} />
          <Route path="/quality" element={<Quality />} />
          <Route path="/lineage" element={<Lineage />} />
          <Route path="/roi" element={<ROI />} />
        </Routes>
      </main>
    </div>
  );
}
