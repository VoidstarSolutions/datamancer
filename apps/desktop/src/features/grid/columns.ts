export type ColumnKind =
  "text" | "price" | "size" | "volume" | "percent" | "time" | "state" | "data";

export interface ColumnInfo {
  label: string;
  kind: ColumnKind;
}

/**
 * How the page draws each column the daemon can offer. Which columns show,
 * and in what order, comes only from the view's arrangement; a column id
 * missing here is not drawn.
 */
export const COLUMNS: Record<string, ColumnInfo> = {
  symbol: { label: "Symbol", kind: "text" },
  provider: { label: "Source", kind: "text" },
  assetClass: { label: "Class", kind: "text" },
  last: { label: "Last", kind: "price" },
  changePct: { label: "Chg %", kind: "percent" },
  open: { label: "Open", kind: "price" },
  high: { label: "High", kind: "price" },
  low: { label: "Low", kind: "price" },
  volume: { label: "Volume", kind: "volume" },
  bid: { label: "Bid", kind: "price" },
  ask: { label: "Ask", kind: "price" },
  fresh: { label: "Fresh", kind: "state" },
  data: { label: "Data", kind: "data" },
  lastSize: { label: "Last size", kind: "size" },
  bidSize: { label: "Bid size", kind: "size" },
  askSize: { label: "Ask size", kind: "size" },
  close: { label: "Close", kind: "price" },
  priorClose: { label: "Prior close", kind: "price" },
  spread: { label: "Spread", kind: "price" },
  mid: { label: "Mid", kind: "price" },
  change: { label: "Change", kind: "price" },
  dayRange: { label: "Day range", kind: "price" },
  tradeDataState: { label: "Trade data", kind: "data" },
  quoteDataState: { label: "Quote data", kind: "data" },
  dayDataState: { label: "Day data", kind: "data" },
  lastTs: { label: "Last time", kind: "time" },
  quoteTs: { label: "Quote time", kind: "time" },
  dayTs: { label: "Day time", kind: "time" },
};
