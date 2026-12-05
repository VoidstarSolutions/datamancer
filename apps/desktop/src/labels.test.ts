import { describe, expect, it } from "vitest";
import {
  changeUnavailableLabel,
  connectionText,
  dataStateLabel,
  modeLabel,
  providerStateLabel,
  rowStateLabel,
} from "./labels";

describe("labels", () => {
  it("modeLabel", () => {
    expect(modeLabel("paper")).toBe("PAPER");
    expect(modeLabel("live")).toBe("LIVE");
    expect(modeLabel("not_reported")).toBe("MODE NOT REPORTED");
  });

  it("dataStateLabel", () => {
    expect(dataStateLabel("realtime")).toBe("real-time");
    expect(dataStateLabel("delayed")).toBe("delayed");
    expect(dataStateLabel("frozen")).toBe("frozen");
    expect(dataStateLabel("delayed_frozen")).toBe("delayed, market closed");
    expect(dataStateLabel("unknown")).toBe("unknown");
  });

  it("rowStateLabel", () => {
    expect(rowStateLabel("awaiting_data")).toBe("waiting for data");
    expect(rowStateLabel("live")).toBe("live");
    expect(rowStateLabel("stale")).toBe("stale");
    expect(rowStateLabel("gapped")).toBe("gap");
    expect(rowStateLabel("disconnected")).toBe("disconnected");
    expect(rowStateLabel("refused")).toBe("refused");
  });

  it("changeUnavailableLabel", () => {
    expect(changeUnavailableLabel("no_session_close")).toBe(
      "no session close for this asset class",
    );
    expect(changeUnavailableLabel("no_history")).toBe(
      "no prior close fetched from history",
    );
    expect(changeUnavailableLabel("feed_mismatch")).toBe(
      "the history feed differs from the live feed",
    );
  });

  it("providerStateLabel", () => {
    expect(providerStateLabel("connected")).toBe("connected");
    expect(providerStateLabel("connecting")).toBe("connecting");
    expect(providerStateLabel("disconnected")).toBe("disconnected");
    expect(providerStateLabel("unauthenticated")).toBe("not signed in");
    expect(providerStateLabel("companion_unreachable")).toBe(
      "companion app unreachable",
    );
    expect(providerStateLabel("disabled")).toBe("disabled");
    expect(providerStateLabel("idle")).toBe("idle");
  });

  it("an unknown provider state is shown as received, underscores as spaces", () => {
    expect(providerStateLabel("rate_limited_soon" as never)).toBe(
      "rate limited soon",
    );
  });

  it("connectionText", () => {
    expect(
      connectionText({ state: "connecting", attempt: 1, afterLoss: false }),
    ).toBe("Connecting to the datamancer daemon…");
    expect(
      connectionText({ state: "connecting", attempt: 2, afterLoss: true }),
    ).toBe("Lost the connection to the daemon. Reconnecting…");
    expect(
      connectionText({
        state: "waiting",
        attempt: 2,
        retryInSecs: 5,
        afterLoss: false,
        reason: "refused",
      }),
    ).toBe(
      "Cannot reach the daemon: refused. Trying again in 5 s (attempt 2).",
    );
    expect(
      connectionText({
        state: "waiting",
        attempt: 3,
        retryInSecs: 4,
        afterLoss: true,
        reason: "not ready",
      }),
    ).toBe(
      "Lost the connection to the daemon. not ready. Trying again in 4 s (attempt 3).",
    );
    expect(
      connectionText({
        state: "waiting",
        attempt: 3,
        retryInSecs: 4,
        afterLoss: true,
        reason: "not ready",
      }),
    ).not.toContain("Cannot reach the daemon");
    expect(connectionText({ state: "refused", reason: "bad key" })).toBe(
      "Cannot connect: bad key",
    );
    expect(connectionText({ state: "connected", daemonVersion: "0.9.0" })).toBe(
      "",
    );
  });
});
