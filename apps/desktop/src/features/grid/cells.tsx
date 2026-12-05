import { For, Show, type Component, type JSX } from "solid-js";
import {
  changeUnavailableLabel,
  dataStateLabel,
  rowStateLabel,
} from "../../labels";
import { formatPrice, formatVolume } from "../../state/decimal";
import { Pill, type PillTone } from "../../ui/Pill";
import type { DataState, UnservedView, WireRow } from "../../wire";
import type { ColumnInfo } from "./columns";
import styles from "./Grid.module.css";

export const CONNECTION_LOST = "connection lost";
const NOT_SERVED = "not served";

const NS_PER_MS = 1_000_000n;
const NANOS = /^\d+$/;

/** The local date and time of a nanosecond timestamp, or null if it is not one. */
function instant(ns: string): Date | null {
  if (!NANOS.test(ns)) return null;
  // BigInt division keeps the full value exact; the millisecond count fits a Date.
  const date = new Date(Number(BigInt(ns) / NS_PER_MS));
  return Number.isNaN(date.getTime()) ? null : date;
}

function timeOfDay(date: Date): string {
  return date.toLocaleTimeString(undefined, { hourCycle: "h23" });
}

function dataTone(state: DataState): PillTone {
  if (state === "realtime") return "ok";
  if (state === "unknown") return "muted";
  return "warn";
}

const DATA_KEYS = [
  { letter: "T", kind: "trade", field: "tradeDataState" },
  { letter: "Q", kind: "quote", field: "quoteDataState" },
  { letter: "D", kind: "day", field: "dayDataState" },
] as const;

type ShownKind = "trade" | "quote" | "day";

/** Whether the daemon does not serve `kind` for `row`. */
function isNotServed(
  unserved: UnservedView[],
  row: WireRow,
  kind: ShownKind,
): boolean {
  return unserved.some((u) => u.key === row.key && u.kinds.includes(kind));
}

const DataPills: Component<{
  row: WireRow;
  unserved: UnservedView[];
  connected: boolean;
}> = (props) => {
  const notServed = (kind: ShownKind) =>
    isNotServed(props.unserved, props.row, kind);
  return (
    <span class={styles.pills}>
      <Show
        when={props.connected}
        fallback={<Pill tone="muted">{CONNECTION_LOST}</Pill>}
      >
        <For each={DATA_KEYS}>
          {(entry) => (
            <Pill
              tone={
                notServed(entry.kind)
                  ? "muted"
                  : dataTone(props.row[entry.field])
              }
            >
              {`${entry.letter} ${
                notServed(entry.kind)
                  ? NOT_SERVED
                  : dataStateLabel(props.row[entry.field])
              }`}
            </Pill>
          )}
        </For>
      </Show>
    </span>
  );
};

const SINGLE_DATA_FIELD = {
  tradeDataState: { field: "tradeDataState", kind: "trade" },
  quoteDataState: { field: "quoteDataState", kind: "quote" },
  dayDataState: { field: "dayDataState", kind: "day" },
} as const;

interface CellProps {
  id: string;
  info: ColumnInfo;
  row: WireRow;
  unserved: UnservedView[];
  connected: boolean;
}

/** Text of a nullable field; "-" when the board has no value. */
function plain(value: string | null): string {
  return value ?? "-";
}

function fieldOf(row: WireRow, id: string): string | null {
  const value = (row as unknown as Record<string, unknown>)[id];
  return typeof value === "string" ? value : null;
}

export const Cell: Component<CellProps> = (props) => {
  /** The Fresh cell's text. */
  const fresh = (): string => {
    const { row } = props;
    // While down nothing reads live: the row's state is the lost daemon's.
    if (!props.connected) return CONNECTION_LOST;
    // A row no kind is served for is not waiting: nothing will come.
    if (
      row.state === "awaiting_data" &&
      DATA_KEYS.every((entry) => isNotServed(props.unserved, row, entry.kind))
    ) {
      return NOT_SERVED;
    }
    return row.stateDetail !== null &&
      (row.state === "disconnected" || row.state === "refused")
      ? `${rowStateLabel(row.state)}: ${row.stateDetail}`
      : rowStateLabel(row.state);
  };

  const value = (): JSX.Element => {
    const { id, info, row } = props;
    switch (info.kind) {
      case "state":
        return fresh();
      case "data": {
        if (id === "data") {
          return (
            <DataPills
              row={row}
              unserved={props.unserved}
              connected={props.connected}
            />
          );
        }
        if (!props.connected) return CONNECTION_LOST;
        const single = SINGLE_DATA_FIELD[id as keyof typeof SINGLE_DATA_FIELD];
        if (isNotServed(props.unserved, row, single.kind)) return NOT_SERVED;
        return dataStateLabel(row[single.field]);
      }
      case "percent": {
        if (row.changePct === null) return "";
        return `${formatPrice(row.changePct)}%`;
      }
      case "time": {
        const text = fieldOf(row, id);
        if (text === null) return "-";
        const date = instant(text);
        return date === null ? text : timeOfDay(date);
      }
      case "volume":
        return formatVolume(fieldOf(row, id));
      case "price":
      case "size":
        // dayRange is a price too; anything that is not a plain decimal is
        // shown as sent.
        if (id === "last" && row.last === null && row.close !== null) {
          return formatPrice(row.close);
        }
        return formatPrice(fieldOf(row, id));
      case "text":
        return plain(fieldOf(row, id));
    }
  };

  const title = (): string | undefined => {
    const { id, info, row } = props;
    // The cell clips long text; the tooltip carries all of it.
    if (info.kind === "state") return fresh();
    if (id === "changePct" && row.changePct === null) {
      return row.changeUnavailable === null
        ? undefined
        : changeUnavailableLabel(row.changeUnavailable);
    }
    if (id === "last" && row.last === null && row.close !== null) {
      return "day close: this source sends no trades";
    }
    if (info.kind === "time") {
      const text = fieldOf(row, id);
      const date = text === null ? null : instant(text);
      return date === null ? undefined : date.toLocaleString();
    }
    return undefined;
  };

  return (
    <div
      role="cell"
      class={styles.cell}
      data-kind={props.info.kind}
      title={title()}
    >
      {value()}
    </div>
  );
};
