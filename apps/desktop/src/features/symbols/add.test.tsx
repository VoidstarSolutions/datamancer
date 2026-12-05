import { clearMocks, mockIPC } from "@tauri-apps/api/mocks";
import {
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
} from "@solidjs/testing-library";
import { createSignal } from "solid-js";
import { afterEach, describe, expect, it, vi } from "vitest";
import App from "../../App";
import { row } from "../../fixtures/row.sample";
import { status } from "../../fixtures/status.sample";
import type { InstrumentArg, ProviderView, StatusView } from "../../wire";
import { AddSymbol } from "./AddSymbol";

type EventInternals = { unregisterListener?: () => void };
const eventInternals = () =>
  window as unknown as { __TAURI_EVENT_PLUGIN_INTERNALS__?: EventInternals };

afterEach(() => {
  // Unmount first: the page unsubscribes through the hook removed below.
  cleanup();
  clearMocks();
  delete eventInternals().__TAURI_EVENT_PLUGIN_INTERNALS__;
});

const crypto: ProviderView = {
  provider: "alpaca-crypto",
  state: "connected",
  detail: null,
};
const equities: ProviderView = {
  provider: "alpaca",
  state: "connected",
  detail: null,
};

const symbolField = () => screen.getByRole<HTMLInputElement>("textbox");
const providerSelect = () =>
  screen.getByRole<HTMLSelectElement>("combobox", { name: "Provider" });
const classSelect = () =>
  screen.getByRole<HTMLSelectElement>("combobox", { name: "Asset class" });
const addButton = () => screen.getByRole("button", { name: "Add" });

function type(text: string) {
  fireEvent.input(symbolField(), { target: { value: text } });
}

describe("AddSymbol", () => {
  it("sends the trimmed text with the chosen provider and class, then clears", () => {
    const onAdd = vi.fn<(i: InstrumentArg) => void>();
    render(() => (
      <AddSymbol providers={[equities, crypto]} connected onAdd={onAdd} />
    ));
    fireEvent.change(providerSelect(), { target: { value: "alpaca-crypto" } });
    fireEvent.change(classSelect(), { target: { value: "crypto" } });
    type(" BTC/USD ");
    fireEvent.click(addButton());
    expect(onAdd).toHaveBeenCalledExactlyOnceWith({
      provider: "alpaca-crypto",
      assetClass: "crypto",
      symbol: "BTC/USD",
    });
    expect(symbolField().value).toBe("");
  });

  it("offers only equity and crypto", () => {
    render(() => (
      <AddSymbol providers={[equities]} connected onAdd={vi.fn()} />
    ));
    const values = Array.from(classSelect().options).map((o) => o.value);
    expect(values).toEqual(["equity", "crypto"]);
  });

  it("submits on Enter and keeps focus in the field for the next symbol", () => {
    const onAdd = vi.fn<(i: InstrumentArg) => void>();
    render(() => <AddSymbol providers={[equities]} connected onAdd={onAdd} />);
    symbolField().focus();
    type("AAPL");
    fireEvent.keyDown(symbolField(), { key: "Enter" });
    expect(onAdd).toHaveBeenCalledExactlyOnceWith({
      provider: "alpaca",
      assetClass: "equity",
      symbol: "AAPL",
    });
    expect(symbolField().value).toBe("");
    expect(symbolField()).toHaveFocus();
  });

  it("moves focus to the field after the Add button sends", () => {
    render(() => (
      <AddSymbol providers={[equities]} connected onAdd={vi.fn()} />
    ));
    type("MSFT");
    fireEvent.click(addButton());
    expect(symbolField()).toHaveFocus();
  });

  it("focuses the field in its own click handler", () => {
    render(() => (
      <AddSymbol providers={[equities]} connected onAdd={vi.fn()} />
    ));
    expect(symbolField()).not.toHaveFocus();
    fireEvent.click(symbolField());
    expect(symbolField()).toHaveFocus();
  });

  it("sends nothing for an empty field and keeps focus in it", () => {
    const onAdd = vi.fn<(i: InstrumentArg) => void>();
    render(() => <AddSymbol providers={[equities]} connected onAdd={onAdd} />);
    type("   ");
    fireEvent.click(addButton());
    expect(symbolField()).toHaveFocus();
    // A second Enter after a symbol was sent finds the field empty.
    type("AAPL");
    fireEvent.keyDown(symbolField(), { key: "Enter" });
    fireEvent.keyDown(symbolField(), { key: "Enter" });
    expect(onAdd).toHaveBeenCalledExactlyOnceWith({
      provider: "alpaca",
      assetClass: "equity",
      symbol: "AAPL",
    });
    expect(symbolField()).toHaveFocus();
  });

  it("does not send on Enter while a composition is in progress", () => {
    const onAdd = vi.fn<(i: InstrumentArg) => void>();
    render(() => <AddSymbol providers={[equities]} connected onAdd={onAdd} />);
    type("AAPL");
    fireEvent.keyDown(symbolField(), { key: "Enter", isComposing: true });
    expect(onAdd).not.toHaveBeenCalled();
    expect(symbolField().value).toBe("AAPL");
  });

  it("while not connected disables Add and says so beside it", () => {
    render(() => (
      <AddSymbol providers={[]} connected={false} onAdd={vi.fn()} />
    ));
    expect(addButton()).toBeDisabled();
    expect(screen.getByText("Not connected to the daemon")).toBeInTheDocument();
    expect(screen.queryByText(/No providers reported/)).toBeNull();
  });

  it("links the reason to the disabled Add button", () => {
    render(() => <AddSymbol providers={[]} connected onAdd={vi.fn()} />);
    const reason = screen.getByText("No providers reported by the daemon");
    expect(reason.id).not.toBe("");
    expect(addButton()).toHaveAttribute("aria-describedby", reason.id);
  });

  it("keeps the provider options when a status repeats the same names", () => {
    const [providers, setProviders] = createSignal<ProviderView[]>([
      equities,
      crypto,
    ]);
    render(() => (
      <AddSymbol providers={providers()} connected onAdd={vi.fn()} />
    ));
    const before = Array.from(providerSelect().options);
    // A new status paint: new objects, same names.
    setProviders([{ ...equities }, { ...crypto, detail: "slow" }]);
    const after = Array.from(providerSelect().options);
    expect(after).toHaveLength(2);
    expect(after[0]).toBe(before[0]);
    expect(after[1]).toBe(before[1]);
  });

  it("with no providers disables Add and says why beside it", () => {
    const onAdd = vi.fn();
    render(() => <AddSymbol providers={[]} connected onAdd={onAdd} />);
    expect(addButton()).toBeDisabled();
    expect(
      screen.getByText("No providers reported by the daemon"),
    ).toBeInTheDocument();
    expect(providerSelect()).toBeDisabled();
    expect(providerSelect()).toHaveDisplayValue("No providers");
    type("AAPL");
    fireEvent.keyDown(symbolField(), { key: "Enter" });
    expect(onAdd).not.toHaveBeenCalled();
  });

  it("shows no reason while providers exist", () => {
    render(() => (
      <AddSymbol providers={[equities]} connected onAdd={vi.fn()} />
    ));
    expect(screen.queryByText(/No providers reported/)).toBeNull();
    expect(addButton()).toBeEnabled();
  });

  it("picks a provider when they appear and follows the list when one goes", () => {
    const [providers, setProviders] = createSignal<ProviderView[]>([]);
    const onAdd = vi.fn<(i: InstrumentArg) => void>();
    render(() => <AddSymbol providers={providers()} connected onAdd={onAdd} />);
    expect(addButton()).toBeDisabled();

    setProviders([equities, crypto]);
    expect(addButton()).toBeEnabled();
    expect(providerSelect().value).toBe("alpaca");

    fireEvent.change(providerSelect(), { target: { value: "alpaca-crypto" } });
    expect(providerSelect().value).toBe("alpaca-crypto");

    // The chosen provider goes; the select must show the one that is sent.
    setProviders([equities]);
    expect(providerSelect().value).toBe("alpaca");
    type("AAPL");
    fireEvent.click(addButton());
    expect(onAdd).toHaveBeenCalledWith(
      expect.objectContaining({ provider: "alpaca" }),
    );

    // It coming back does not silently move the selection again.
    setProviders([equities, crypto]);
    expect(providerSelect().value).toBe("alpaca");

    setProviders([]);
    expect(addButton()).toBeDisabled();
  });
});

function install(
  current: StatusView = status,
  rows: unknown[] = [],
  fail?: string,
) {
  eventInternals().__TAURI_EVENT_PLUGIN_INTERNALS__ = {
    unregisterListener: () => undefined,
  };
  const sent: { cmd: string; args: unknown }[] = [];
  const handlers = new Map<string, number>();
  mockIPC((cmd, args) => {
    const a = args as { event?: string; handler?: number };
    if (cmd === "plugin:event|listen" && a.event && a.handler !== undefined) {
      handlers.set(a.event, a.handler);
      return 1;
    }
    if (cmd === "status_state") return current;
    if (cmd === "rows_state") return rows;
    if (cmd === "add_symbol" || cmd === "remove_symbol") {
      sent.push({ cmd, args });
      if (fail !== undefined) throw new Error(fail);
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
  return { sent, emit };
}

describe("the page's add and remove", () => {
  it("Add invokes add_symbol with the instrument", async () => {
    const { sent } = install({ ...status, providers: [crypto] });
    render(() => <App />);
    await screen.findByText("daemon 0.9.0");
    fireEvent.change(classSelect(), { target: { value: "crypto" } });
    type(" BTC/USD ");
    fireEvent.click(addButton());
    await waitFor(() => {
      expect(sent).toEqual([
        {
          cmd: "add_symbol",
          args: {
            instrument: {
              provider: "alpaca-crypto",
              assetClass: "crypto",
              symbol: "BTC/USD",
            },
          },
        },
      ]);
    });
  });

  it("the row's remove button invokes remove_symbol with its key", async () => {
    const { sent } = install(status, [row]);
    render(() => <App />);
    fireEvent.click(
      await screen.findByRole("button", {
        name: "Remove AAPL from alpaca",
      }),
    );
    await waitFor(() => {
      expect(sent).toEqual([
        { cmd: "remove_symbol", args: { key: "alpaca|equity|AAPL" } },
      ]);
    });
  });

  it("moves focus to the symbol field after a remove", async () => {
    const { emit } = install(status, [row]);
    render(() => <App />);
    const remove = await screen.findByRole("button", {
      name: "Remove AAPL from alpaca",
    });
    fireEvent.click(remove);
    expect(document.activeElement).toBe(symbolField());
    // The row goes, and focus stays where it was put.
    emit("rows", { changed: [], removed: [row.key], noticesChanged: false });
    await waitFor(() => {
      expect(
        screen.queryByRole("button", { name: "Remove AAPL from alpaca" }),
      ).toBeNull();
    });
    expect(document.activeElement).toBe(symbolField());
  });

  it("add and remove show a dismissed error again, as every command does", async () => {
    const text = "AAPL on alpaca is already on this view";
    for (const act of [
      () => {
        type("AAPL");
        fireEvent.click(addButton());
      },
      () => {
        fireEvent.click(
          screen.getByRole("button", { name: "Remove AAPL from alpaca" }),
        );
      },
    ]) {
      const { emit } = install({ ...status, actionError: text }, [row]);
      const view = render(() => <App />);
      await screen.findByText(text);
      fireEvent.click(
        screen.getByRole("button", { name: "Dismiss this message" }),
      );
      expect(screen.queryByText(text)).toBeNull();
      act();
      emit("status", { ...status, actionError: text });
      expect(await screen.findByText(text)).toBeInTheDocument();
      view.unmount();
      clearMocks();
    }
  });

  it("shows a command the page could not deliver in the action-error line", async () => {
    install(status, [], "daemon down");
    render(() => <App />);
    await screen.findByText("daemon 0.9.0");
    type("AAPL");
    fireEvent.click(addButton());
    expect(await screen.findByText("daemon down")).toBeInTheDocument();
  });
});
