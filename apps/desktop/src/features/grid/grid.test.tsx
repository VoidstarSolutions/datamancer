import { fireEvent, render, screen, within } from "@solidjs/testing-library";
import { createSignal } from "solid-js";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { row as sample } from "../../fixtures/row.sample";
import { status } from "../../fixtures/status.sample";
import type { ColumnSpec, UnservedView, WireRow } from "../../wire";
import { COLUMNS } from "./columns";
import { Grid, type GridProps } from "./Grid";

const columns = (ids: string[]): ColumnSpec[] =>
  ids.map((id) => ({ id, visible: true, width: null }));

const defaults = status.views.arrangement.columns;

function rowsOf(count: number): WireRow[] {
  return Array.from({ length: count }, (_, i) => ({
    ...sample,
    key: `alpaca|equity|S${String(i)}`,
    symbol: `S${String(i)}`,
  }));
}

function view(over: Partial<GridProps> = {}) {
  return render(() => (
    <Grid
      rows={[sample]}
      columns={defaults}
      unserved={[]}
      connected={true}
      providers={status.providers}
      onRemove={() => undefined}
      {...over}
    />
  ));
}

function only<T>(items: (T | undefined)[], at = 0): T {
  const item = items[at];
  if (item === undefined) throw new Error(`no item at ${String(at)}`);
  return item;
}

const bodyRows = () =>
  screen.getAllByRole("row").filter((r) => r.hasAttribute("data-state"));

beforeEach(() => {
  // jsdom lays nothing out; the scroll container is 400 px tall.
  vi.spyOn(HTMLElement.prototype, "clientHeight", "get").mockReturnValue(400);
});
afterEach(() => {
  vi.restoreAllMocks();
});

describe("remove control", () => {
  it("is a trailing cell in each row under its own column header", () => {
    const onRemove = vi.fn<(key: string) => void>();
    view({ onRemove });
    const headers = screen.getAllByRole("columnheader");
    expect(headers.at(-1)).toHaveTextContent("Remove");
    const cells = within(only(bodyRows())).getAllByRole("cell");
    const button = within(only(cells.slice(-1))).getByRole("button", {
      name: "Remove AAPL from alpaca",
    });
    expect(cells).toHaveLength(headers.length);
    fireEvent.click(button);
    expect(onRemove).toHaveBeenCalledExactlyOnceWith("alpaca|equity|AAPL");
    expect(button).toHaveFocus();
  });
});

describe("display fixes", () => {
  it("sends one remove for a double click", () => {
    const onRemove = vi.fn<(key: string) => void>();
    view({ onRemove });
    const button = screen.getByRole("button", {
      name: "Remove AAPL from alpaca",
    });
    fireEvent.click(button);
    fireEvent.click(button);
    expect(onRemove).toHaveBeenCalledExactlyOnceWith("alpaca|equity|AAPL");
  });

  it("gives the Data and Fresh columns room and keeps set widths", () => {
    view({
      columns: [
        ...columns(["symbol", "fresh", "data"]),
        { id: "last", visible: true, width: 120 },
      ],
    });
    expect(
      screen.getByRole("table").style.getPropertyValue("--grid-cols"),
    ).toBe("minmax(72px, 1fr) minmax(130px, 1.2fr) minmax(310px, 1.6fr) 120px");
  });

  it("carries the whole Fresh text as a tooltip, since the cell can clip", () => {
    view({
      rows: [{ ...sample, state: "refused", stateDetail: "not entitled" }],
      columns: columns(["fresh"]),
    });
    expect(screen.getByText("refused: not entitled")).toHaveAttribute(
      "title",
      "refused: not entitled",
    );
  });

  it("says not served, not waiting, when no kind is served for a row", () => {
    const waiting = { ...sample, state: "awaiting_data" } as const;
    const all: UnservedView[] = [
      { key: waiting.key, kinds: ["trade", "quote", "day"] },
    ];
    const first = view({
      rows: [waiting],
      unserved: all,
      columns: columns(["fresh"]),
    });
    expect(
      only(within(only(bodyRows())).getAllByRole("cell")).textContent,
    ).toBe("not served");
    first.unmount();

    view({
      rows: [waiting],
      unserved: [{ key: waiting.key, kinds: ["trade"] }],
      columns: columns(["fresh"]),
    });
    expect(
      only(within(only(bodyRows())).getAllByRole("cell")).textContent,
    ).toBe("waiting for data");
  });
});

describe("COLUMNS", () => {
  it("knows exactly the ids of the default arrangement", () => {
    expect(Object.keys(COLUMNS).sort()).toEqual(
      defaults.map((c) => c.id).sort(),
    );
  });

  it("draws only visible columns it knows", () => {
    view({
      columns: [...columns(["symbol", "nonsense"]), ...defaults.slice(3, 4)],
    });
    expect(
      screen.getAllByRole("columnheader").map((h) => h.textContent),
    ).toEqual(["Symbol", "Last", "Remove"]);
  });
});

describe("Grid", () => {
  it("draws only the visible rows", () => {
    view({ rows: rowsOf(1000) });
    const drawn = bodyRows().length;
    expect(drawn).toBeGreaterThan(0);
    expect(drawn).toBeLessThan(40);
    expect(screen.getByRole("table")).toHaveAttribute("aria-rowcount", "1001");
  });

  it("changes the drawn rows when the grid scrolls", () => {
    view({ rows: rowsOf(1000) });
    expect(screen.queryByText("S500")).toBeNull();
    const scroller = screen.getByTestId("grid-scroll");
    scroller.scrollTop = 500 * 24;
    fireEvent.scroll(scroller);
    expect(screen.getByText("S500")).toBeInTheDocument();
    expect(screen.queryByText("S0")).toBeNull();
    expect(bodyRows().length).toBeLessThan(40);
  });

  it("re-measures when the window is resized", () => {
    view({ rows: rowsOf(1000) });
    const before = bodyRows().length;
    vi.spyOn(HTMLElement.prototype, "clientHeight", "get").mockReturnValue(800);
    fireEvent(window, new Event("resize"));
    expect(bodyRows().length).toBeGreaterThan(before);
  });

  it("measures once rows arrive after an empty start", () => {
    const [rows, setRows] = createSignal<WireRow[]>([]);
    render(() => (
      <Grid
        rows={rows()}
        columns={defaults}
        unserved={[]}
        connected={true}
        providers={[]}
        onRemove={() => undefined}
      />
    ));
    setRows(rowsOf(1000));
    expect(bodyRows().length).toBeGreaterThan(20);
    expect(bodyRows().length).toBeLessThan(40);
  });

  it("refused and disconnected rows say why", () => {
    view({
      rows: [
        { ...sample, key: "a", state: "refused", stateDetail: "not entitled" },
        { ...sample, key: "b", state: "disconnected", stateDetail: "socket" },
        { ...sample, key: "c", state: "stale", stateDetail: "ignored" },
      ],
    });
    expect(screen.getByText("refused: not entitled")).toBeInTheDocument();
    expect(screen.getByText("disconnected: socket")).toBeInTheDocument();
    expect(screen.getByText("stale")).toBeInTheDocument();
  });

  it("shows data states per kind", () => {
    const states = {
      ...sample,
      tradeDataState: "realtime",
      quoteDataState: "delayed",
      dayDataState: "unknown",
    } as const;
    const first = view({ rows: [states] });
    expect(screen.getByText("T real-time")).toBeInTheDocument();
    expect(screen.getByText("Q delayed")).toBeInTheDocument();
    expect(screen.getByText("D unknown")).toBeInTheDocument();
    first.unmount();

    view({ rows: [states], unserved: [{ key: states.key, kinds: ["trade"] }] });
    expect(screen.getByText("T not served")).toBeInTheDocument();
    expect(screen.getByText("Q delayed")).toBeInTheDocument();
  });

  it("dims rows and hides every data state while not connected", () => {
    const live = {
      ...sample,
      tradeDataState: "realtime",
      quoteDataState: "realtime",
      dayDataState: "realtime",
    } as const;
    view({
      rows: [live, { ...live, key: "k2" }],
      connected: false,
      columns: [
        ...defaults.filter((c) => c.id === "data"),
        ...columns([
          "tradeDataState",
          "quoteDataState",
          "dayDataState",
          "fresh",
        ]),
      ],
    });
    for (const r of bodyRows())
      expect(r).toHaveAttribute("data-dimmed", "true");
    expect(screen.queryByText(/real-time/)).toBeNull();
    expect(screen.queryByText("live")).toBeNull();
    const first = only(bodyRows());
    // One pill in the Data column, three data-state columns and the Fresh
    // column: the same fact is not said three times in one cell.
    expect(within(first).getAllByText("connection lost")).toHaveLength(5);
    expect(within(first).queryByText(/^[TQD] /)).toBeNull();
  });

  it("reads not served in a data-state column for an unserved kind", () => {
    const states = {
      ...sample,
      tradeDataState: "realtime",
      quoteDataState: "delayed",
    } as const;
    const singles = columns(["tradeDataState", "quoteDataState"]);
    const unserved: UnservedView[] = [{ key: states.key, kinds: ["trade"] }];
    const first = view({ rows: [states], unserved, columns: singles });
    const cells = within(only(bodyRows())).getAllByRole("cell");
    expect(only(cells, 0).textContent).toBe("not served");
    expect(only(cells, 1).textContent).toBe("delayed");
    first.unmount();

    // Connection lost wins over not served.
    view({ rows: [states], unserved, columns: singles, connected: false });
    const lost = within(only(bodyRows())).getAllByRole("cell");
    expect(only(lost, 0).textContent).toBe("connection lost");
  });

  it("does not dim rows while connected", () => {
    view();
    expect(only(bodyRows())).not.toHaveAttribute("data-dimmed");
  });

  it("falls back to the day close with a label", () => {
    view({
      rows: [{ ...sample, last: null, close: "231.4" }],
      columns: columns(["last"]),
    });
    const cell = screen.getByText("231.4");
    expect(cell).toHaveAttribute(
      "title",
      "day close: this source sends no trades",
    );
  });

  it("says why change % is blank", () => {
    view({
      rows: [
        { ...sample, changePct: null, changeUnavailable: "no_session_close" },
      ],
      columns: columns(["changePct"]),
    });
    expect(
      screen.getByTitle("no session close for this asset class"),
    ).toBeInTheDocument();
  });

  it("formats prices, percents, sizes, volume and times without floats", () => {
    view({
      rows: [
        {
          ...sample,
          last: "1234567.125",
          changePct: "-1.5",
          lastSize: "1000000",
          volume: "12345678",
          dayRange: "1.2 - 3.4",
          lastTs: "1700000000123456789",
          quoteTs: "not a time",
          dayTs: null,
        },
      ],
      columns: columns([
        "last",
        "changePct",
        "lastSize",
        "volume",
        "dayRange",
        "lastTs",
        "quoteTs",
        "dayTs",
      ]),
    });
    const cells = within(only(bodyRows())).getAllByRole("cell");
    expect(cells.map((c) => c.textContent).slice(0, 5)).toEqual([
      "1,234,567.125",
      "-1.5%",
      "1,000,000",
      "12.3M",
      "1.2 - 3.4",
    ]);
    expect(only(cells, 5).textContent).toMatch(/^\d\d:\d\d:\d\d$/);
    expect(only(cells, 5)).toHaveAttribute("title");
    expect(only(cells, 6).textContent).toBe("not a time");
    expect(only(cells, 7).textContent).toBe("-");
  });

  it("lists providers in the empty state", () => {
    view({ rows: [] });
    expect(screen.getByText("No symbols on this view.")).toBeInTheDocument();
    expect(screen.getByText("alpaca: connected")).toBeInTheDocument();
    expect(screen.getByText("ibkr: not signed in")).toBeInTheDocument();
    expect(
      screen.getByText(
        "A provider is enabled by adding its [provider.<id>] section to the daemon's config.",
      ),
    ).toBeInTheDocument();
  });

  it("says when the daemon reports no providers, and how to enable one", () => {
    view({ rows: [], providers: [] });
    expect(
      screen.getByText("The daemon reports no providers yet."),
    ).toBeInTheDocument();
    expect(
      screen.getByText(
        "A provider is enabled by adding its [provider.<id>] section to the daemon's config.",
      ),
    ).toBeInTheDocument();
  });

  it("says only that the view is empty while not connected", () => {
    view({ rows: [], providers: [], connected: false });
    expect(screen.getByText("No symbols on this view.")).toBeInTheDocument();
    expect(screen.queryByText(/no providers/)).toBeNull();
    expect(screen.queryByText(/A provider is enabled/)).toBeNull();
    expect(screen.queryByRole("list")).toBeNull();
  });
});
