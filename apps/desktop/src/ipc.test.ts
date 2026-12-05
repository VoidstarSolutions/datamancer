import { clearMocks, mockIPC } from "@tauri-apps/api/mocks";
import { afterEach, describe, expect, it, vi } from "vitest";
import { row } from "./fixtures/row.sample";
import { status } from "./fixtures/status.sample";
import {
  addSymbol,
  clearNotices,
  removeSymbol,
  retryConnection,
  rowsState,
  startBoard,
  statusState,
} from "./ipc";
import type { WireDelta } from "./wire";

type EventInternals = { unregisterListener?: () => void };
const eventInternals = () =>
  window as unknown as { __TAURI_EVENT_PLUGIN_INTERNALS__?: EventInternals };

const internals = () =>
  (
    window as unknown as {
      __TAURI_INTERNALS__: { runCallback(id: number, data: unknown): void };
    }
  ).__TAURI_INTERNALS__;

afterEach(() => {
  clearMocks();
});

describe("ipc", () => {
  it("add_symbol carries the instrument", async () => {
    const handler = vi.fn();
    mockIPC((cmd, args) => handler(cmd, args));
    await addSymbol({
      provider: "alpaca",
      assetClass: "equity",
      symbol: "AAPL",
    });
    expect(handler).toHaveBeenCalledWith("add_symbol", {
      instrument: { provider: "alpaca", assetClass: "equity", symbol: "AAPL" },
    });
  });

  it("the other commands use their names and argument keys", async () => {
    const handler = vi.fn();
    mockIPC((cmd, args) => handler(cmd, args));
    await removeSymbol("alpaca|equity|AAPL");
    await retryConnection();
    await clearNotices("alpaca");
    expect(handler).toHaveBeenCalledWith("remove_symbol", {
      key: "alpaca|equity|AAPL",
    });
    expect(handler).toHaveBeenCalledWith("retry_connection", {});
    expect(handler).toHaveBeenCalledWith("clear_notices", {
      provider: "alpaca",
    });
  });

  it("reads both states", async () => {
    mockIPC((cmd) => (cmd === "status_state" ? status : [row]));
    expect(await statusState()).toEqual(status);
    expect(await rowsState()).toEqual([row]);
  });

  it("startBoard subscribes before it reads, then replays buffered deltas", async () => {
    const order: string[] = [];
    const handlers = new Map<string, number>();
    const delta: WireDelta = {
      changed: [row],
      removed: [],
      noticesChanged: false,
    };
    const internals = () =>
      (
        window as unknown as {
          __TAURI_INTERNALS__: { runCallback(id: number, data: unknown): void };
        }
      ).__TAURI_INTERNALS__;
    mockIPC((cmd, args) => {
      const a = args as { event?: string; handler?: number };
      if (cmd === "plugin:event|listen" && a.event && a.handler !== undefined) {
        order.push(`listen:${a.event}`);
        handlers.set(a.event, a.handler);
        return 1;
      }
      order.push(cmd);
      if (cmd === "status_state") return status;
      if (cmd === "rows_state") {
        // A delta lands while the snapshot is still being read.
        internals().runCallback(handlers.get("rows") ?? -1, {
          event: "rows",
          id: 1,
          payload: delta,
        });
        return [];
      }
      return null;
    });
    const seen: string[] = [];
    const stop = await startBoard({
      status: () => seen.push("status"),
      snapshot: () => seen.push("snapshot"),
      delta: () => seen.push("delta"),
    });
    expect(order.slice(0, 2)).toEqual(["listen:status", "listen:rows"]);
    expect(order.slice(2).sort()).toEqual(["rows_state", "status_state"]);
    expect(seen).toEqual(["status", "snapshot", "delta"]);
    stop();
  });

  it("startBoard replays a status event buffered during start-up after the read", async () => {
    const handlers = new Map<string, number>();
    const later = { ...status, actionError: "later" };
    mockIPC((cmd, args) => {
      const a = args as { event?: string; handler?: number };
      if (cmd === "plugin:event|listen" && a.event && a.handler !== undefined) {
        handlers.set(a.event, a.handler);
        return 1;
      }
      if (cmd === "status_state") {
        // A newer status lands while the first is still being read.
        internals().runCallback(handlers.get("status") ?? -1, {
          event: "status",
          id: 1,
          payload: later,
        });
        return status;
      }
      if (cmd === "rows_state") return [];
      return null;
    });
    const seen: (string | null)[] = [];
    const stop = await startBoard({
      status: (s) => seen.push(s.actionError),
      snapshot: () => seen.push("snapshot"),
      delta: () => seen.push("delta"),
    });
    expect(seen).toEqual([null, "snapshot", "later"]);
    stop();
  });

  it("startBoard leaves no listener behind when the second subscription fails", async () => {
    // The mocks do not provide the event plugin's unregister hook.
    eventInternals().__TAURI_EVENT_PLUGIN_INTERNALS__ = {
      unregisterListener: () => undefined,
    };
    const calls: string[] = [];
    mockIPC((cmd, args) => {
      calls.push(cmd);
      const a = args as { event?: string; handler?: number };
      if (cmd === "plugin:event|listen") {
        if (a.event === "rows") throw new Error("no rows event");
        return 1;
      }
      return null;
    });
    await expect(
      startBoard({
        status: () => undefined,
        snapshot: () => undefined,
        delta: () => undefined,
      }),
    ).rejects.toThrow("no rows event");
    // The status listener, made before the failure, is removed.
    expect(calls.filter((c) => c === "plugin:event|unlisten")).toHaveLength(1);
    delete eventInternals().__TAURI_EVENT_PLUGIN_INTERNALS__;
  });
});
