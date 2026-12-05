import { describe, expect, it } from "vitest";
import { row as sample } from "../fixtures/row.sample";
import type { WireRow } from "../wire";
import { createRowStore } from "./rows";

const row = (key: string): WireRow => ({ ...sample, key });

describe("row store", () => {
  it("applies a delta: removed first, known keys replaced in place, unknown appended", () => {
    const store = createRowStore();
    store.applySnapshot([row("a"), row("b")]);
    store.applyDelta({
      changed: [{ ...row("a"), last: "2" }, row("c")],
      removed: ["b"],
      noticesChanged: false,
    });
    expect(store.rows().map((r) => r.key)).toEqual(["a", "c"]);
    expect(store.rows()[0]?.last).toBe("2");
  });

  it("keeps insertion order when a middle row changes", () => {
    const store = createRowStore();
    store.applySnapshot([row("a"), row("b"), row("c")]);
    store.applyDelta({
      changed: [{ ...row("b"), last: "9" }],
      removed: [],
      noticesChanged: false,
    });
    expect(store.rows().map((r) => r.key)).toEqual(["a", "b", "c"]);
  });

  it("re-adds a key removed in the same delta at the end", () => {
    const store = createRowStore();
    store.applySnapshot([row("a"), row("b")]);
    store.applyDelta({
      changed: [row("a")],
      removed: ["a"],
      noticesChanged: false,
    });
    expect(store.rows().map((r) => r.key)).toEqual(["b", "a"]);
  });

  it("replaces everything on a snapshot", () => {
    const store = createRowStore();
    store.applySnapshot([row("a")]);
    store.applySnapshot([row("z")]);
    expect(store.rows().map((r) => r.key)).toEqual(["z"]);
  });
});
