import { NavLink, Route, Routes } from "react-router-dom";
import { DefinitionDetail } from "./routes/definitions/DefinitionDetail";
import { DefinitionsList } from "./routes/definitions/DefinitionsList";
import { EntitiesLookup } from "./routes/entities/EntitiesLookup";
import { EntityDetail } from "./routes/entities/EntityDetail";
import { RunDetailView } from "./routes/runs/RunDetailView";
import { RunsList } from "./routes/runs/RunsList";

const NAV = [
  { to: "/definitions", label: "Definitions" },
  { to: "/runs", label: "Runs" },
  { to: "/entities", label: "Entities" },
];

export function App() {
  return (
    <div className="min-h-screen bg-slate-50 text-slate-900">
      <header className="border-b border-slate-200 bg-white">
        <div className="mx-auto flex max-w-7xl items-center gap-6 px-4 py-3">
          <span className="font-mono text-sm font-semibold tracking-tight">
            keelflow
          </span>
          <nav className="flex gap-1">
            {NAV.map((n) => (
              <NavLink
                key={n.to}
                to={n.to}
                className={({ isActive }) =>
                  `rounded px-3 py-1.5 text-sm ${
                    isActive
                      ? "bg-slate-900 text-white"
                      : "text-slate-600 hover:bg-slate-100"
                  }`
                }
              >
                {n.label}
              </NavLink>
            ))}
          </nav>
        </div>
      </header>
      <main className="mx-auto max-w-7xl px-4 py-6">
        <Routes>
          <Route path="/" element={<RunsList />} />
          <Route path="/definitions" element={<DefinitionsList />} />
          <Route path="/definitions/:kind/:name" element={<DefinitionDetail />} />
          <Route path="/runs" element={<RunsList />} />
          <Route path="/runs/:runId" element={<RunDetailView />} />
          <Route path="/entities" element={<EntitiesLookup />} />
          <Route path="/entities/:type/:id" element={<EntityDetail />} />
        </Routes>
      </main>
    </div>
  );
}
