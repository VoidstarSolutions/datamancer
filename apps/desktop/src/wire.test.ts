import { describe, expect, it } from "vitest";
import { row } from "./fixtures/row.sample";
import { status } from "./fixtures/status.sample";
import { statusRefused } from "./fixtures/status.refused.sample";
import { statusWaiting } from "./fixtures/status.waiting.sample";
import type { InstrumentArg, WireDelta } from "./wire";

describe("wire shapes", () => {
  it("types the generated fixtures", () => {
    expect(status.mode).toBe("not_reported");
    expect(typeof row.last).toBe("string");
    expect(row.priorCloseAdjustment).toBeNull();
  });

  it("types the waiting and refused connection states", () => {
    expect(statusWaiting.connection).toEqual({
      state: "waiting",
      attempt: 2,
      retryInSecs: 4,
      afterLoss: true,
      reason: "the daemon did not answer",
    });
    expect(statusRefused.connection.state).toBe("refused");
    expect(statusRefused).not.toHaveProperty("daemonVersion");
  });

  it("types the delta and the instrument argument", () => {
    const delta: WireDelta = {
      changed: [row],
      removed: [],
      noticesChanged: false,
    };
    const arg: InstrumentArg = {
      provider: "alpaca",
      assetClass: "crypto",
      symbol: "BTC/USD",
    };
    expect(delta.changed[0]?.key).toBe(row.key);
    expect(arg.assetClass).toBe("crypto");
  });
});
