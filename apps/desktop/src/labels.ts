import type {
  ChangeUnavailable,
  ConnectionView,
  DataState,
  ModeView,
  ProviderState,
  WireState,
} from "./wire";

/** A value the page has no words for is shown as received, underscores as spaces. */
function asReceived(value: string): string {
  return value.replaceAll("_", " ");
}

export function modeLabel(mode: ModeView): string {
  switch (mode) {
    case "paper":
      return "PAPER";
    case "live":
      return "LIVE";
    case "not_reported":
      return "MODE NOT REPORTED";
    default:
      return asReceived(String(mode));
  }
}

export function connectionText(connection: ConnectionView): string {
  const lost = "Lost the connection to the daemon.";
  switch (connection.state) {
    case "connecting":
      return connection.afterLoss
        ? `${lost} Reconnecting…`
        : "Connecting to the datamancer daemon…";
    case "waiting": {
      const retry = `Trying again in ${String(connection.retryInSecs)} s (attempt ${String(connection.attempt)}).`;
      return connection.afterLoss
        ? `${lost} ${connection.reason}. ${retry}`
        : `Cannot reach the daemon: ${connection.reason}. ${retry}`;
    }
    case "refused":
      return `Cannot connect: ${connection.reason}`;
    case "connected":
      return "";
  }
}

export function providerStateLabel(state: ProviderState): string {
  switch (state) {
    case "connected":
      return "connected";
    case "connecting":
      return "connecting";
    case "disconnected":
      return "disconnected";
    case "unauthenticated":
      return "not signed in";
    case "companion_unreachable":
      return "companion app unreachable";
    case "disabled":
      return "disabled";
    case "idle":
      return "idle";
    default:
      return asReceived(String(state));
  }
}

export function rowStateLabel(state: WireState): string {
  switch (state) {
    case "awaiting_data":
      return "waiting for data";
    case "live":
      return "live";
    case "stale":
      return "stale";
    case "gapped":
      return "gap";
    case "disconnected":
      return "disconnected";
    case "refused":
      return "refused";
    default:
      return asReceived(String(state));
  }
}

export function dataStateLabel(state: DataState): string {
  switch (state) {
    case "realtime":
      return "real-time";
    case "delayed":
      return "delayed";
    case "frozen":
      return "frozen";
    case "delayed_frozen":
      return "delayed, market closed";
    case "unknown":
      return "unknown";
    default:
      return asReceived(String(state));
  }
}

export function changeUnavailableLabel(reason: ChangeUnavailable): string {
  switch (reason) {
    case "no_session_close":
      return "no session close for this asset class";
    case "no_history":
      return "no prior close fetched from history";
    case "feed_mismatch":
      return "the history feed differs from the live feed";
    default:
      return asReceived(String(reason));
  }
}
