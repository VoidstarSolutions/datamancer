import { clearMocks, mockIPC } from "@tauri-apps/api/mocks";
import { cleanup, fireEvent, render, screen } from "@solidjs/testing-library";
import { afterEach, describe, expect, it, vi } from "vitest";
import App from "./App";
import { row } from "./fixtures/row.sample";
import { status } from "./fixtures/status.sample";
import type { StatusView } from "./wire";

type EventInternals = { unregisterListener?: () => void };
const eventInternals = () =>
  window as unknown as { __TAURI_EVENT_PLUGIN_INTERNALS__?: EventInternals };

afterEach(() => {
  // Unmount first: the page unsubscribes through the hook removed below.
  cleanup();
  clearMocks();
  delete eventInternals().__TAURI_EVENT_PLUGIN_INTERNALS__;
});

function install(current: StatusView = status) {
  // The mocks do not provide the event plugin's unregister hook.
  let failing = false;
  let commandFailure: string | null = null;
  eventInternals().__TAURI_EVENT_PLUGIN_INTERNALS__ = {
    unregisterListener: () => undefined,
  };
  const calls: string[] = [];
  const handlers = new Map<string, number>();
  mockIPC((cmd, args) => {
    calls.push(cmd);
    const a = args as { event?: string; handler?: number };
    if (cmd === "plugin:event|listen" && a.event && a.handler !== undefined) {
      handlers.set(a.event, a.handler);
      return 1;
    }
    if (cmd === "status_state") {
      if (failing) throw new Error("daemon down");
      return current;
    }
    if (cmd === "rows_state") return [];
    if (commandFailure !== null && !cmd.startsWith("plugin:")) {
      throw new Error(commandFailure);
    }
    return null;
  });
  const emit = (event: string, payload: unknown) => {
    const internals = (
      window as unknown as {
        __TAURI_INTERNALS__: { runCallback(id: number, data: unknown): void };
      }
    ).__TAURI_INTERNALS__;
    internals.runCallback(handlers.get(event) ?? -1, {
      event,
      id: 1,
      payload,
    });
  };
  return {
    calls,
    emit,
    setFailing: (value: boolean) => {
      failing = value;
    },
    failCommands: (message: string | null) => {
      commandFailure = message;
    },
  };
}

describe("App", () => {
  it("names the product in the one banner and shows the status once read", async () => {
    install();
    render(() => <App />);
    expect(screen.getByRole("banner")).toHaveTextContent("Datamancer");
    expect(await screen.findByText("MODE NOT REPORTED")).toBeInTheDocument();
    expect(screen.getByText("daemon 0.9.0")).toBeInTheDocument();
    expect(screen.getByText("0 rows")).toBeInTheDocument();
    expect(screen.getAllByRole("banner")).toHaveLength(1);
  });

  it("shows the first-connect banner until the status arrives", async () => {
    install();
    render(() => <App />);
    expect(screen.getByRole("alert")).toHaveTextContent(
      "Connecting to the datamancer daemon…",
    );
    await screen.findByText("daemon 0.9.0");
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("Retry now sends retry_connection", async () => {
    const { calls } = install({
      ...status,
      connection: {
        state: "waiting",
        attempt: 2,
        retryInSecs: 3,
        afterLoss: false,
        reason: "refused",
      },
    });
    render(() => <App />);
    const retry = await screen.findByRole("button", { name: "Retry now" });
    fireEvent.click(retry);
    expect(document.activeElement).toBe(retry);
    await vi.waitFor(() => {
      expect(calls).toContain("retry_connection");
    });
  });

  it("clearing a notice sends clear_notices", async () => {
    const { calls } = install();
    render(() => <App />);
    fireEvent.click(
      await screen.findByRole("button", { name: "Clear notices from alpaca" }),
    );
    await vi.waitFor(() => {
      expect(calls).toContain("clear_notices");
    });
  });

  it("a dismissed action error stays hidden until a different one arrives", async () => {
    const { emit } = install({ ...status, actionError: "no such symbol" });
    render(() => <App />);
    expect(await screen.findByText("no such symbol")).toBeInTheDocument();
    fireEvent.click(
      screen.getByRole("button", { name: "Dismiss this message" }),
    );
    expect(screen.queryByText("no such symbol")).toBeNull();

    emit("status", { ...status, actionError: "no such symbol" });
    expect(screen.queryByText("no such symbol")).toBeNull();

    emit("status", { ...status, actionError: "limit reached" });
    expect(await screen.findByText("limit reached")).toBeInTheDocument();

    // After the driver clears it, the first text shows again if it recurs.
    emit("status", { ...status, actionError: null });
    emit("status", { ...status, actionError: "no such symbol" });
    expect(await screen.findByText("no such symbol")).toBeInTheDocument();
  });

  it("counts rows from a delta and stops listening on unmount", async () => {
    const { emit } = install();
    const view = render(() => <App />);
    await screen.findByText("0 rows");
    emit("rows", { changed: [row], removed: [], noticesChanged: false });
    expect(await screen.findByText("1 row")).toBeInTheDocument();
    view.unmount();
  });

  it("sending a command shows a dismissed error again when it repeats", async () => {
    const { emit } = install({
      ...status,
      actionError: "AAPL is already on this view",
    });
    render(() => <App />);
    await screen.findByText("AAPL is already on this view");
    fireEvent.click(
      screen.getByRole("button", { name: "Dismiss this message" }),
    );
    expect(screen.queryByText("AAPL is already on this view")).toBeNull();

    // The driver sets the same text again without clearing it first.
    fireEvent.click(
      screen.getByRole("button", { name: "Clear notices from alpaca" }),
    );
    emit("status", { ...status, actionError: "AAPL is already on this view" });
    expect(
      await screen.findByText("AAPL is already on this view"),
    ).toBeInTheDocument();
  });

  it("a command that fails again shows its dismissed error again", async () => {
    const { failCommands } = install();
    render(() => <App />);
    const clear = await screen.findByRole("button", {
      name: "Clear notices from alpaca",
    });
    failCommands("daemon down");
    fireEvent.click(clear);
    expect(await screen.findByText("daemon down")).toBeInTheDocument();
    fireEvent.click(
      screen.getByRole("button", { name: "Dismiss this message" }),
    );
    expect(screen.queryByText("daemon down")).toBeNull();

    fireEvent.click(clear);
    expect(await screen.findByText("daemon down")).toBeInTheDocument();
  });

  it("a failed start shows only the failure and Retry starts again", async () => {
    const { setFailing, calls } = install();
    setFailing(true);
    render(() => <App />);
    expect(
      await screen.findByText(
        "The page could not read the daemon's state: daemon down",
      ),
    ).toBeInTheDocument();
    expect(
      screen.queryByText(/Connecting to the datamancer daemon/),
    ).toBeNull();
    expect(screen.queryByRole("alert")).toBeNull();
    await vi.waitFor(() => {
      expect(calls.filter((c) => c === "plugin:event|unlisten")).toHaveLength(
        2,
      );
    });

    setFailing(false);
    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByText("daemon 0.9.0")).toBeInTheDocument();
    expect(screen.queryByText(/could not read the daemon/)).toBeNull();
  });
});
