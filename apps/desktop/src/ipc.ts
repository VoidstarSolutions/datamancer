// The page's only door to the Tauri API.
import { invoke } from "@tauri-apps/api/core";
import { listen } from "@tauri-apps/api/event";
import type { COMMANDS } from "./fixtures/commands";
import type { InstrumentArg, StatusView, WireDelta, WireRow } from "./wire";

type Command = (typeof COMMANDS)[number];

const STATUS_EVENT = "status";
const ROWS_EVENT = "rows";

function call<T>(name: Command, args?: Record<string, unknown>): Promise<T> {
  return invoke<T>(name, args);
}

export function statusState(): Promise<StatusView> {
  return call("status_state");
}

export function rowsState(): Promise<WireRow[]> {
  return call("rows_state");
}

export function addSymbol(instrument: InstrumentArg): Promise<void> {
  return call("add_symbol", { instrument });
}

export function removeSymbol(key: string): Promise<void> {
  return call("remove_symbol", { key });
}

export function retryConnection(): Promise<void> {
  return call("retry_connection");
}

export function clearNotices(provider: string): Promise<void> {
  return call("clear_notices", { provider });
}

export function onStatus(cb: (s: StatusView) => void): Promise<() => void> {
  return listen<StatusView>(STATUS_EVENT, (e) => {
    cb(e.payload);
  });
}

export function onRows(cb: (d: WireDelta) => void): Promise<() => void> {
  return listen<WireDelta>(ROWS_EVENT, (e) => {
    cb(e.payload);
  });
}

export interface BoardSinks {
  status(s: StatusView): void;
  snapshot(rows: WireRow[]): void;
  delta(d: WireDelta): void;
}

/**
 * The start-up order: subscribe to both events first, then read both states,
 * then replay what arrived meanwhile, so nothing between the read and the
 * subscription is lost. Returns the function that unsubscribes both. On any
 * failure every listener already made is removed before the error is thrown.
 * A status or delta buffered during the read is replayed after it; one older
 * than the read is shown briefly and the next event brings the page level.
 */
export async function startBoard(sinks: BoardSinks): Promise<() => void> {
  let live = false;
  const deltas: WireDelta[] = [];
  let latestStatus: StatusView | null = null;
  let offStatus: (() => void) | null = null;
  let offRows: (() => void) | null = null;
  const stop = () => {
    offStatus?.();
    offRows?.();
  };
  try {
    offStatus = await onStatus((s) => {
      if (live) sinks.status(s);
      else latestStatus = s;
    });
    offRows = await onRows((d) => {
      if (live) sinks.delta(d);
      else deltas.push(d);
    });
    const [status, rows] = await Promise.all([statusState(), rowsState()]);
    sinks.status(status);
    sinks.snapshot(rows);
    if (latestStatus !== null) sinks.status(latestStatus);
    for (const d of deltas) sinks.delta(d);
  } catch (error) {
    stop();
    throw error;
  }
  live = true;
  return stop;
}
