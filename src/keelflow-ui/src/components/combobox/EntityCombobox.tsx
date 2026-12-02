import { useQuery } from "@tanstack/react-query";
import { useEffect, useRef, useState } from "react";
import { useNavigate } from "react-router-dom";
import { api } from "../../api/client";

// Async entity lookup — never enumerates the table unbounded; the
// endpoint is always filtered + limited server-side.

export function EntityCombobox() {
  const [q, setQ] = useState("");
  const [debounced, setDebounced] = useState("");
  const [open, setOpen] = useState(false);
  const navigate = useNavigate();
  const boxRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    const t = setTimeout(() => setDebounced(q), 250);
    return () => clearTimeout(t);
  }, [q]);

  useEffect(() => {
    const close = (e: MouseEvent) => {
      if (!boxRef.current?.contains(e.target as Node)) setOpen(false);
    };
    document.addEventListener("mousedown", close);
    return () => document.removeEventListener("mousedown", close);
  }, []);

  const { data, isFetching } = useQuery({
    queryKey: ["entity-search", debounced],
    queryFn: () => api.searchEntities({ q: debounced || undefined, limit: 20 }),
    enabled: open,
  });

  return (
    <div ref={boxRef} className="relative w-full max-w-xl">
      <input
        value={q}
        onChange={(e) => {
          setQ(e.target.value);
          setOpen(true);
        }}
        onFocus={() => setOpen(true)}
        placeholder="Search entities by id — type to filter…"
        className="w-full rounded-md border border-slate-300 px-3 py-2 text-sm shadow-sm focus:border-blue-500 focus:outline-none"
      />
      {open && (
        <div className="absolute z-10 mt-1 max-h-80 w-full overflow-auto rounded-md border border-slate-200 bg-white shadow-lg">
          {isFetching && (
            <div className="px-3 py-2 text-xs text-slate-400">searching…</div>
          )}
          {!isFetching && (!data || data.length === 0) && (
            <div className="px-3 py-2 text-xs text-slate-400">no entities</div>
          )}
          {data?.map((hit) => (
            <button
              key={`${hit.entity_type}:${hit.entity_id}`}
              className="flex w-full items-center justify-between px-3 py-2 text-left text-sm hover:bg-slate-50"
              onClick={() => {
                setOpen(false);
                navigate(
                  `/entities/${encodeURIComponent(hit.entity_type)}/${encodeURIComponent(hit.entity_id)}`,
                );
              }}
            >
              <span>
                <span className="font-mono text-xs text-slate-400">
                  {hit.entity_type}
                </span>{" "}
                {hit.entity_id}
              </span>
              <span className="badge badge-neutral">{hit.state}</span>
            </button>
          ))}
        </div>
      )}
    </div>
  );
}
