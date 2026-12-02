import { Link } from "react-router-dom";
import type { SeriesEntry } from "../../api/types";

// Display renderer — pure config-driven, spec/08+09. The series arrives
// fully merged from the server; this component's ONLY job is type →
// component mapping. No reordering, no re-typing, no merging here.

const STATUS_TONES: Record<string, string> = {
  done: "success",
  running: "info",
  queued: "neutral",
  waiting: "info",
  claimed: "info",
  failed: "danger",
  stalled: "danger",
  cancelled: "warning",
  dormant: "neutral",
  succeeded: "success",
  rejected: "warning",
};

function toneClass(tone: string | undefined): string {
  return `badge badge-${tone ?? "neutral"}`;
}

function formatNumber(value: unknown, params: Record<string, unknown> | null): string {
  if (typeof value !== "number") return String(value ?? "");
  const decimals = params?.decimals as number | undefined;
  const s = decimals !== undefined ? value.toFixed(decimals) : value.toLocaleString();
  const unit = params?.unit as string | undefined;
  return unit ? `${s} ${unit}` : s;
}

function formatDatetime(value: unknown, params: Record<string, unknown> | null): string {
  if (value == null) return "";
  const d =
    typeof value === "number"
      ? new Date(value * 1000)
      : new Date(String(value));
  if (Number.isNaN(d.getTime())) return String(value);
  const fmt = (params?.format as string) ?? "iso";
  switch (fmt) {
    case "date":
      return d.toLocaleDateString();
    case "time":
      return d.toLocaleTimeString();
    case "relative": {
      const secs = (d.getTime() - Date.now()) / 1000;
      const abs = Math.abs(secs);
      const rtf = new Intl.RelativeTimeFormat(undefined, { numeric: "auto" });
      if (abs < 60) return rtf.format(Math.round(secs), "second");
      if (abs < 3600) return rtf.format(Math.round(secs / 60), "minute");
      if (abs < 86400) return rtf.format(Math.round(secs / 3600), "hour");
      return rtf.format(Math.round(secs / 86400), "day");
    }
    default:
      return d.toLocaleString();
  }
}

function safeHref(value: unknown): string | null {
  // spec/08 §7 — http/https/mailto only, everything else renders inert
  const s = String(value ?? "");
  return /^(https?:|mailto:)/i.test(s) ? s : null;
}

function Badge({ value, params }: { value: unknown; params: Record<string, unknown> | null }) {
  const str = String(value ?? "");
  const tones = params?.tones as Record<string, string> | undefined;
  const tone = tones?.[str] ?? (params?.tone as string) ?? "neutral";
  return <span className={toneClass(tone)}>{str}</span>;
}

function StatusPill({ value }: { value: unknown }) {
  const str = String(value ?? "");
  const tone = STATUS_TONES[str] ?? "neutral";
  return <span className={toneClass(tone)}>{str}</span>;
}

function TableView({ value, params }: { value: unknown; params: Record<string, unknown> | null }) {
  const rows = Array.isArray(value) ? (value as Record<string, unknown>[]) : [];
  const cols = (params?.columns as { key: string; label?: string; type?: string; params?: Record<string, unknown> }[]) ?? [];
  if (!rows.length) return <span className="text-slate-400">empty</span>;
  return (
    <div className="overflow-x-auto">
      <table className="min-w-full text-xs">
        <thead>
          <tr className="border-b border-slate-200 text-left text-slate-500">
            {cols.map((c) => (
              <th key={c.key} className="px-2 py-1 font-medium">{c.label ?? c.key}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((row, i) => (
            <tr key={i} className="border-b border-slate-100">
              {cols.map((c) => (
                <td key={c.key} className="px-2 py-1">
                  <EntryValue
                    entry={{
                      key: c.key, label: c.label ?? c.key,
                      type: c.type ?? "text",
                      value: row?.[c.key],
                      params: c.params ?? null, pinned: false,
                    }}
                  />
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

export function EntryValue({
  entry,
  siblings,
}: {
  entry: SeriesEntry;
  siblings?: SeriesEntry[];
}) {
  const { type, value, params } = entry;

  // null renders as an explicit empty marker — never a dropped entry
  if (value === null || value === undefined) {
    return <span className="text-slate-300">—</span>;
  }
  // type-mismatch guard (spec/09 §2): wrong-shaped values render raw
  // with a warning badge instead of crashing the panel
  const mismatch = (expect: string) => (
    <span>
      <span className="font-mono text-xs">{JSON.stringify(value)}</span>{" "}
      <span className="badge badge-warning">expected {expect}</span>
    </span>
  );

  switch (type) {
    case "text":
      return <span className="whitespace-pre-wrap">{String(value)}</span>;
    case "number": {
      // numeric strings are the lossless decimal representation
      // (spec/09) — parse for formatting, badge the truly non-numeric
      const num = typeof value === "number" ? value
        : typeof value === "string" && value.trim() !== "" && !Number.isNaN(Number(value))
          ? Number(value) : null;
      if (num === null) return mismatch("number");
      return <span className="tabular-nums">{formatNumber(num, params)}</span>;
    }
    case "currency": {
      const num = typeof value === "number" ? value
        : typeof value === "string" && value.trim() !== "" && !Number.isNaN(Number(value))
          ? Number(value) : null;
      if (num === null) return mismatch("number");
      const cur = (params?.currency as string) ?? "USD";
      return (
        <span className="tabular-nums">
          {num.toLocaleString(undefined, { style: "currency", currency: cur })}
        </span>
      );
    }
    case "datetime":
      return <span>{formatDatetime(value, params)}</span>;
    case "duration": {
      const num = typeof value === "number" ? value
        : typeof value === "string" && !Number.isNaN(Number(value))
          ? Number(value) : null;
      if (num === null) return mismatch("number");
      const ms = (params?.unit as string) === "milliseconds" ? num : num * 1000;
      const s = ms / 1000;
      const text =
        s < 60 ? `${s.toFixed(1)}s`
        : s < 3600 ? `${Math.floor(s / 60)}m ${Math.round(s % 60)}s`
        : `${Math.floor(s / 3600)}h ${Math.round((s % 3600) / 60)}m`;
      return <span>{text}</span>;
    }
    case "boolean": {
      const labels = params?.labels as [string, string] | undefined;
      const on = Boolean(value);
      return (
        <span className={toneClass(on ? "success" : "neutral")}>
          {labels?.[on ? 0 : 1] ?? (on ? "yes" : "no")}
        </span>
      );
    }
    case "status":
      return <StatusPill value={value} />;
    case "badge":
      return <Badge value={value} params={params} />;
    case "link": {
      const href = safeHref(value);
      if (!href) return <span className="font-mono text-xs">{String(value)}</span>;
      const label = (params?.label as string) ?? href;
      return (
        <a href={href} target="_blank" rel="noreferrer"
           className="text-blue-600 underline decoration-dotted">
          {label}
        </a>
      );
    }
    case "run-link":
      return (
        <Link to={`/runs/${encodeURIComponent(String(value))}`}
              className="font-mono text-xs text-blue-600 underline decoration-dotted">
          {String(value)}
        </Link>
      );
    case "job-link":
      return <span className="font-mono text-xs">{String(value)}</span>;
    case "entity-link": {
      // spec/08 §6: entity_type pairs from the same object when present —
      // without it the value renders as inert text, never a broken link
      const typeEntry = siblings?.find(
        (s) => s.key.endsWith("entity_type") || s.key === "entity_type",
      );
      const etype = typeEntry?.value ?? "invoice";
      if (!typeEntry) {
        return <span className="font-mono text-xs">{String(value)}</span>;
      }
      return (
        <Link
          to={`/entities/${encodeURIComponent(String(etype))}/${encodeURIComponent(String(value))}`}
          className="font-mono text-xs text-blue-600 underline decoration-dotted"
        >
          {String(value)}
        </Link>
      );
    }
    case "code":
      return (
        <code className="rounded bg-slate-100 px-1 py-0.5 font-mono text-xs">
          {String(value)}
        </code>
      );
    case "error":
      return (
        <pre className="whitespace-pre-wrap rounded bg-red-50 p-2 font-mono text-xs text-red-800">
          {String(value)}
        </pre>
      );
    case "list": {
      if (!Array.isArray(value)) return mismatch("array");
      const itemType = (params?.item_type as string) ?? "text";
      return (
        <ul className="space-y-0.5">
          {value.map((v, i) => (
            <li key={i}>
              <EntryValue entry={{
                key: "", label: "", type: itemType, value: v,
                params: null, pinned: false,
              }} />
            </li>
          ))}
        </ul>
      );
    }
    case "table":
      return <TableView value={value} params={params} />;
    case "json":
    default:
      return (
        <pre className="overflow-x-auto rounded bg-slate-100 p-2 font-mono text-xs">
          {JSON.stringify(value, null, 2)}
        </pre>
      );
  }
}

export function SeriesView({ entries }: { entries: SeriesEntry[] }) {
  if (!entries.length) {
    return <p className="text-xs text-slate-400">no data</p>;
  }
  return (
    <dl className="space-y-2">
      {entries.map((e, i) => (
        <div key={`${e.key}-${i}`}>
          <dt className="text-xs font-medium text-slate-500">
            {e.label}
            {e.pinned && <span className="ml-1 text-slate-300" title="pinned">★</span>}
          </dt>
          <dd className="mt-0.5 text-sm">
            <EntryValue entry={e} siblings={entries} />
          </dd>
        </div>
      ))}
    </dl>
  );
}
