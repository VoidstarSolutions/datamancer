import { createSignal, type Accessor } from "solid-js";
import type { WireDelta, WireRow } from "../wire";

export interface RowStore {
  rows: Accessor<WireRow[]>;
  applySnapshot(rows: WireRow[]): void;
  applyDelta(delta: WireDelta): void;
}

/** Rows in insertion order; a delta removes first, then replaces or appends. */
export function createRowStore(): RowStore {
  const [rows, setRows] = createSignal<WireRow[]>([]);
  return {
    rows,
    applySnapshot(next) {
      setRows([...next]);
    },
    applyDelta(delta) {
      const gone = new Set(delta.removed);
      const next = rows().filter((r) => !gone.has(r.key));
      for (const row of delta.changed) {
        const at = next.findIndex((r) => r.key === row.key);
        if (at >= 0) next[at] = row;
        else next.push(row);
      }
      setRows(next);
    },
  };
}
