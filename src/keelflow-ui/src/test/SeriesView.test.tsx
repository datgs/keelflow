import { render, screen } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { describe, expect, it } from "vitest";
import type { SeriesEntry } from "../api/types";
import { EntryValue, SeriesView } from "../components/display/SeriesView";

// The renderer is the client half of the contract — its obligations are
// spec-pinned (08 §7): XSS-safe links, explicit nulls, type-mismatch
// badges instead of crashes, no reordering.

function entry(partial: Partial<SeriesEntry>): SeriesEntry {
  return {
    key: "k", label: "K", type: "text", value: null,
    params: null, pinned: false, ...partial,
  };
}

function renderValue(e: SeriesEntry) {
  return render(
    <MemoryRouter>
      <EntryValue entry={e} />
    </MemoryRouter>,
  );
}

describe("EntryValue", () => {
  it("renders null as an explicit empty marker, never dropped", () => {
    const { container } = renderValue(entry({ value: null }));
    expect(container.textContent).toBe("—");
  });

  it("renders text plainly", () => {
    renderValue(entry({ type: "text", value: "hello" }));
    expect(screen.getByText("hello")).toBeInTheDocument();
  });

  it("formats currency with the configured ISO code", () => {
    renderValue(entry({
      type: "currency", value: 1250.5,
      params: { currency: "USD" },
    }));
    expect(screen.getByText(/\$1,250\.50/)).toBeInTheDocument();
  });

  it("currency accepts numeric strings (decimal-as-string, spec/09)", () => {
    renderValue(entry({
      type: "currency", value: "42500.00",
      params: { currency: "USD" },
    }));
    expect(screen.getByText(/\$42,500\.00/)).toBeInTheDocument();
    expect(screen.queryByText(/expected number/)).not.toBeInTheDocument();
  });

  it("currency type-mismatch renders raw + badge instead of crashing", () => {
    renderValue(entry({
      type: "currency", value: "not-a-number",
      params: { currency: "USD" },
    }));
    expect(screen.getByText(/expected number/)).toBeInTheDocument();
    expect(screen.getByText(/not-a-number/)).toBeInTheDocument();
  });

  it("XSS: javascript: hrefs render inert, never as anchors", () => {
    renderValue(entry({
      type: "link", value: "javascript:alert(1)",
    }));
    expect(screen.queryByRole("link")).not.toBeInTheDocument();
    // the raw string still shows — as inert text
    expect(screen.getByText("javascript:alert(1)")).toBeInTheDocument();
  });

  it("safe http hrefs render as anchors", () => {
    renderValue(entry({
      type: "link", value: "https://example.com",
      params: { label: "docs" },
    }));
    const a = screen.getByRole("link");
    expect(a).toHaveAttribute("href", "https://example.com");
    expect(a).toHaveTextContent("docs");
  });

  it("badge applies per-value tones from the tones map", () => {
    const { container } = renderValue(entry({
      type: "badge", value: "debit",
      params: { tones: { debit: "info", credit: "success" }, tone: "neutral" },
    }));
    const el = container.querySelector(".badge");
    expect(el).toHaveClass("badge-info");
  });

  it("badge falls back to tone then neutral for unmatched values", () => {
    const { container } = renderValue(entry({
      type: "badge", value: "unknown-value",
      params: { tones: { debit: "info" }, tone: "warning" },
    }));
    expect(container.querySelector(".badge")).toHaveClass("badge-warning");
  });

  it("status uses the engine color map for known statuses", () => {
    const { container } = renderValue(entry({ type: "status", value: "failed" }));
    expect(container.querySelector(".badge")).toHaveClass("badge-danger");
  });

  it("status renders neutral for unknown values — no guessing", () => {
    const { container } = renderValue(entry({ type: "status", value: "weird" }));
    expect(container.querySelector(".badge")).toHaveClass("badge-neutral");
  });

  it("table renders rows through column types", () => {
    render(
      <MemoryRouter>
        <EntryValue entry={entry({
          type: "table",
          value: [
            { account: "131-AR", amount: 1250.5 },
            { account: "511-REV", amount: 1136.82 },
          ],
          params: {
            columns: [
              { key: "account", label: "Account", type: "text" },
              { key: "amount", label: "Amount", type: "currency", params: { currency: "USD" } },
            ],
          },
        })} />
      </MemoryRouter>,
    );
    expect(screen.getByText("131-AR")).toBeInTheDocument();
    expect(screen.getByText(/\$1,250\.50/)).toBeInTheDocument();
    expect(screen.getByText("Account")).toBeInTheDocument();
  });

  it("json renders pretty-printed raw value", () => {
    const { container } = renderValue(entry({
      type: "json", value: { nested: { x: 1 } },
    }));
    expect(container.textContent).toContain('"nested"');
  });
});

describe("entity-link pairing", () => {
  it("renders a router link when entity_type is a sibling entry", () => {
    render(
      <MemoryRouter>
        <SeriesView entries={[
          entry({ key: "entity_type", type: "text", value: "invoice" }),
          entry({ key: "entity_id", type: "entity-link", value: "INV-42" }),
        ]} />
      </MemoryRouter>,
    );
    const a = screen.getByRole("link", { name: "INV-42" });
    expect(a).toHaveAttribute("href", "/entities/invoice/INV-42");
  });

  it("renders inert text when no entity_type sibling exists", () => {
    renderValue(entry({ type: "entity-link", value: "INV-42" }));
    expect(screen.queryByRole("link")).not.toBeInTheDocument();
    expect(screen.getByText("INV-42")).toBeInTheDocument();
  });
});

describe("SeriesView", () => {
  it("renders entries in the exact order received — never reorders", () => {
    render(
      <MemoryRouter>
        <SeriesView entries={[
          entry({ key: "zeta", label: "Zeta", value: "z" }),
          entry({ key: "alpha", label: "Alpha", value: "a" }),
        ]} />
      </MemoryRouter>,
    );
    const labels = screen.getAllByText(/Zeta|Alpha/).map((el) => el.textContent);
    expect(labels).toEqual(["Zeta", "Alpha"]);
  });

  it("empty series renders the honest placeholder", () => {
    render(
      <MemoryRouter>
        <SeriesView entries={[]} />
      </MemoryRouter>,
    );
    expect(screen.getByText("no data")).toBeInTheDocument();
  });
});
