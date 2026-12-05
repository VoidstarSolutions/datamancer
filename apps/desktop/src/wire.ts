// The shapes the Rust side sends the page. Every price, size, volume and
// timestamp is a decimal string; the page never parses one into a float.

export type ConnectionView =
  | { state: "connecting"; attempt: number; afterLoss: boolean }
  | { state: "connected"; daemonVersion: string }
  | {
      state: "waiting";
      attempt: number;
      retryInSecs: number;
      afterLoss: boolean;
      reason: string;
    }
  | { state: "refused"; reason: string };

export type ModeView = "paper" | "live" | "not_reported";

export type ProviderState =
  | "connected"
  | "connecting"
  | "disconnected"
  | "unauthenticated"
  | "companion_unreachable"
  | "disabled"
  | "idle";

export interface ProviderView {
  provider: string;
  state: ProviderState;
  detail: string | null;
}

export interface NoticeView {
  provider: string;
  message: string;
  at: string;
}

export interface ColumnSpec {
  id: string;
  visible: boolean;
  width: number | null;
}

export interface SortKey {
  column: string;
  descending: boolean;
}

export type FilterOp = "contains" | "eq" | "gt" | "gte" | "lt" | "lte";

export interface Filter {
  column: string;
  op: FilterOp;
  value: string;
}

export type BrokerageFilter = "all" | { only: string[] };

export interface Arrangement {
  columns: ColumnSpec[];
  sort: SortKey[];
  filters: Filter[];
  brokerages: BrokerageFilter;
}

export interface ViewsView {
  names: string[];
  active: string;
  arrangement: Arrangement;
}

export interface UnservedView {
  key: string;
  kinds: ("trade" | "quote" | "day")[];
}

export interface StatusView {
  connection: ConnectionView;
  mode: ModeView;
  providers: ProviderView[];
  notices: NoticeView[];
  views: ViewsView;
  unserved: UnservedView[];
  viewsError: string | null;
  saveError: string | null;
  actionError: string | null;
}

export type DataState =
  "realtime" | "delayed" | "frozen" | "delayed_frozen" | "unknown";

export type WireState =
  "awaiting_data" | "live" | "stale" | "gapped" | "disconnected" | "refused";

// The adjustment names `Adjustment::as_str` spells; a closed set.
export type PriorCloseAdjustment =
  "raw" | "split" | "dividend" | "spinoff" | "all";

export type ChangeUnavailable =
  "no_session_close" | "feed_mismatch" | "no_history";

export interface WireRow {
  key: string;
  provider: string;
  assetClass: string;
  symbol: string;
  last: string | null;
  lastSize: string | null;
  bid: string | null;
  bidSize: string | null;
  ask: string | null;
  askSize: string | null;
  open: string | null;
  high: string | null;
  low: string | null;
  close: string | null;
  volume: string | null;
  priorClose: string | null;
  spread: string | null;
  mid: string | null;
  change: string | null;
  changePct: string | null;
  dayRange: string | null;
  priorCloseAdjustment: PriorCloseAdjustment | null;
  changeUnavailable: ChangeUnavailable | null;
  lastTs: string | null;
  quoteTs: string | null;
  dayTs: string | null;
  tradeDataState: DataState;
  quoteDataState: DataState;
  dayDataState: DataState;
  state: WireState;
  stateDetail: string | null;
}

export interface WireDelta {
  changed: WireRow[];
  removed: string[];
  noticesChanged: boolean;
}

// The instrument the page names when it adds a symbol. The daemon's asset
// class selector has a third value, "future".
export interface InstrumentArg {
  provider: string;
  assetClass: "equity" | "crypto" | "future";
  symbol: string;
}
