import {
  For,
  Show,
  createEffect,
  createMemo,
  createSignal,
  createUniqueId,
  type Component,
} from "solid-js";
import { Button } from "../../ui/Button";
import type { InstrumentArg, ProviderView } from "../../wire";
import styles from "./AddSymbol.module.css";

export interface AddSymbolProps {
  /** The providers the daemon reports; Add is off while there are none. */
  providers: ProviderView[];
  /** Whether the daemon is connected; it names why Add is off. */
  connected: boolean;
  /** Sends one instrument; the page routes it through its command wrapper. */
  onAdd: (instrument: InstrumentArg) => void;
  /** Receives the symbol field, so the page can return focus to it. */
  fieldRef?: (field: HTMLInputElement) => void;
}

const NO_PROVIDERS = "No providers reported by the daemon";
const NOT_CONNECTED = "Not connected to the daemon";

function sameNames(a: string[], b: string[]): boolean {
  return a.length === b.length && a.every((name, i) => name === b[i]);
}

const ASSET_CLASSES = [
  { value: "equity", label: "Equity" },
  { value: "crypto", label: "Crypto" },
] as const;

/** Type a symbol, pick where it comes from, and put it on the active view. */
export const AddSymbol: Component<AddSymbolProps> = (props) => {
  const [text, setText] = createSignal("");
  const [chosen, setChosen] = createSignal("");
  const [assetClass, setAssetClass] =
    createSignal<InstrumentArg["assetClass"]>("equity");
  let field: HTMLInputElement | undefined;
  let select: HTMLSelectElement | undefined;
  const reasonId = createUniqueId();

  // The provider names, changed only when the names change: a status paint
  // with the same names keeps the options, so an open select stays open.
  const names = createMemo(() => props.providers.map((p) => p.provider), [], {
    equals: sameNames,
  });
  // The chosen provider if the daemon still lists it, else the first listed,
  // else none.
  const provider = createMemo(() =>
    names().includes(chosen()) ? chosen() : (names()[0] ?? ""),
  );
  // Pin the choice to what the select shows, so a provider that went and came
  // back does not move the selection again unseen.
  createEffect(() => {
    if (provider() !== chosen()) setChosen(provider());
  });
  // The options are rebuilt when the names change; put the selection back.
  createEffect(() => {
    void names();
    if (select) select.value = provider();
  });

  const none = () => names().length === 0;

  // An empty field sends nothing, so a second Enter after a send is a no-op.
  const submit = () => {
    const symbol = text().trim();
    if (!none() && symbol !== "") {
      props.onAdd({ provider: provider(), assetClass: assetClass(), symbol });
      setText("");
    }
    field?.focus();
  };

  return (
    <div class={styles.add}>
      <input
        ref={(el) => {
          field = el;
          props.fieldRef?.(el);
        }}
        type="text"
        class={styles.field}
        aria-label="Symbol"
        placeholder="Symbol"
        autocomplete="off"
        autocapitalize="off"
        spellcheck={false}
        value={text()}
        onInput={(event) => {
          setText(event.currentTarget.value);
        }}
        onClick={(event) => {
          event.currentTarget.focus();
        }}
        onKeyDown={(event) => {
          if (event.key === "Enter" && !event.isComposing) submit();
        }}
      />
      <select
        ref={select}
        class={styles.select}
        aria-label="Provider"
        disabled={none()}
        onChange={(event) => {
          setChosen(event.currentTarget.value);
        }}
      >
        <Show when={!none()} fallback={<option value="">No providers</option>}>
          <For each={names()}>
            {(name) => <option value={name}>{name}</option>}
          </For>
        </Show>
      </select>
      <select
        class={styles.select}
        aria-label="Asset class"
        value={assetClass()}
        onChange={(event) => {
          setAssetClass(
            event.currentTarget.value as InstrumentArg["assetClass"],
          );
        }}
      >
        <For each={ASSET_CLASSES}>
          {(c) => <option value={c.value}>{c.label}</option>}
        </For>
      </select>
      <Button
        disabled={none()}
        describedBy={none() ? reasonId : undefined}
        onClick={submit}
      >
        Add
      </Button>
      <Show when={none()}>
        <span id={reasonId} class={styles.reason}>
          {props.connected ? NO_PROVIDERS : NOT_CONNECTED}
        </span>
      </Show>
    </div>
  );
};
