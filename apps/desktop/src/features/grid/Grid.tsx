import {
  For,
  Show,
  createEffect,
  createMemo,
  createSignal,
  onCleanup,
  type Component,
} from "solid-js";
import { providerStateLabel } from "../../labels";
import type {
  ColumnSpec,
  ProviderView,
  UnservedView,
  WireRow,
} from "../../wire";
import { Button } from "../../ui/Button";
import { Cell } from "./cells";
import { COLUMNS, type ColumnKind } from "./columns";
import { visibleRange } from "./virtual";
import styles from "./Grid.module.css";

const DEFAULT_ROW_HEIGHT = 24;
const OVERSCAN = 10;
const DEFAULT_TRACK = "minmax(72px, 1fr)";
// Wide enough for what they hold: three pills, and a state with its reason.
const TRACKS: Partial<Record<ColumnKind, string>> = {
  state: "minmax(130px, 1.2fr)",
  data: "minmax(310px, 1.6fr)",
};
/** How long a pressed Remove stays off if its row has not gone. */
const REMOVE_HOLD_MS = 3_000;

export interface GridProps {
  rows: WireRow[];
  columns: ColumnSpec[];
  unserved: UnservedView[];
  connected: boolean;
  providers: ProviderView[];
  /** Takes a row off the active view; the page routes it through its wrapper. */
  onRemove: (key: string) => void;
  rowHeight?: number;
}

// While not connected the daemon's providers are unknown, so only the empty
// view is stated.
const EmptyState: Component<{
  providers: ProviderView[];
  connected: boolean;
}> = (props) => (
  <div class={styles.empty}>
    <p>No symbols on this view.</p>
    <Show when={props.connected}>
      <Show
        when={props.providers.length > 0}
        fallback={<p>The daemon reports no providers yet.</p>}
      >
        <ul class={styles.providers}>
          <For each={props.providers}>
            {(p) => <li>{`${p.provider}: ${providerStateLabel(p.state)}`}</li>}
          </For>
        </ul>
      </Show>
      <p>
        A provider is enabled by adding its [provider.&lt;id&gt;] section to the
        daemon&apos;s config.
      </p>
    </Show>
  </div>
);

export const Grid: Component<GridProps> = (props) => {
  const rowHeight = () => props.rowHeight ?? DEFAULT_ROW_HEIGHT;
  const [scrollTop, setScrollTop] = createSignal(0);
  const [viewport, setViewport] = createSignal(0);
  const [scroller, setScroller] = createSignal<HTMLDivElement>();

  // Only columns this page knows are drawn, in the arrangement's order.
  const shown = createMemo(() =>
    props.columns.flatMap((c) => {
      const info = COLUMNS[c.id];
      return c.visible && info ? [{ ...c, info }] : [];
    }),
  );
  const tracks = () =>
    shown()
      .map((c) => {
        if (c.width !== null) return `${String(c.width)}px`;
        // Only the all-kinds Data column holds pills; the others are text.
        const wide = c.info.kind === "data" && c.id !== "data";
        return (wide ? undefined : TRACKS[c.info.kind]) ?? DEFAULT_TRACK;
      })
      .join(" ");

  // A removal's row goes at the next paint; a second press before then
  // would ask for a row that is no longer there.
  const [removing, setRemoving] = createSignal<ReadonlySet<string>>(new Set());
  const timers = new Set<ReturnType<typeof setTimeout>>();
  onCleanup(() => {
    for (const timer of timers) clearTimeout(timer);
  });
  const release = (key: string) => {
    setRemoving((held) => new Set([...held].filter((k) => k !== key)));
  };
  const remove = (key: string) => {
    if (removing().has(key)) return;
    setRemoving((held) => new Set(held).add(key));
    const timer = setTimeout(() => {
      timers.delete(timer);
      release(key);
    }, REMOVE_HOLD_MS);
    timers.add(timer);
    props.onRemove(key);
  };

  // A scroll within the same rows keeps the range, so the slice is not rebuilt.
  const range = createMemo(
    () =>
      visibleRange(
        scrollTop(),
        viewport(),
        rowHeight(),
        props.rows.length,
        OVERSCAN,
      ),
    undefined,
    { equals: (a, b) => a.start === b.start && a.end === b.end },
  );
  const slice = createMemo(() => props.rows.slice(range().start, range().end));

  // The scroller exists only while there are rows, so measuring follows it.
  createEffect(() => {
    const node = scroller();
    if (!node) return;
    const measure = () => {
      setViewport(node.clientHeight);
      setScrollTop(node.scrollTop);
    };
    measure();
    window.addEventListener("resize", measure);
    onCleanup(() => {
      window.removeEventListener("resize", measure);
    });
    if (typeof ResizeObserver !== "undefined") {
      const observer = new ResizeObserver(measure);
      observer.observe(node);
      onCleanup(() => {
        observer.disconnect();
      });
    }
  });

  return (
    <Show
      when={props.rows.length > 0}
      fallback={
        <EmptyState providers={props.providers} connected={props.connected} />
      }
    >
      <div
        role="table"
        aria-label="Board"
        aria-rowcount={props.rows.length + 1}
        class={styles.grid}
        style={{
          "--grid-cols": tracks(),
          "--row-height": `${String(rowHeight())}px`,
        }}
      >
        <div role="row" aria-rowindex={1} class={styles.header}>
          <For each={shown()}>
            {(c) => (
              <div role="columnheader" class={styles.headCell}>
                {c.info.label}
              </div>
            )}
          </For>
          <div role="columnheader" class={styles.headCell}>
            <span class={styles.hidden}>Remove</span>
          </div>
        </div>
        <div
          ref={setScroller}
          role="rowgroup"
          class={styles.scroller}
          data-testid="grid-scroll"
          onScroll={() => {
            const node = scroller();
            if (node) setScrollTop(node.scrollTop);
          }}
        >
          <div
            class={styles.spacer}
            style={{
              "--grid-height": `${String(props.rows.length * rowHeight())}px`,
            }}
          >
            <div
              class={styles.slice}
              style={{
                "--slice-top": `${String(range().start * rowHeight())}px`,
              }}
            >
              <For each={slice()}>
                {(row, i) => (
                  <div
                    role="row"
                    aria-rowindex={range().start + i() + 2}
                    class={styles.row}
                    data-dimmed={props.connected ? undefined : "true"}
                    data-state={row.state}
                  >
                    <For each={shown()}>
                      {(c) => (
                        <Cell
                          id={c.id}
                          info={c.info}
                          row={row}
                          unserved={props.unserved}
                          connected={props.connected}
                        />
                      )}
                    </For>
                    <div role="cell" class={styles.removeCell}>
                      <Button
                        label={`Remove ${row.symbol} from ${row.provider}`}
                        onClick={() => {
                          remove(row.key);
                        }}
                      >
                        ×
                      </Button>
                    </div>
                  </div>
                )}
              </For>
            </div>
          </div>
        </div>
      </div>
    </Show>
  );
};
