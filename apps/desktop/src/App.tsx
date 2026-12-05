import {
  createEffect,
  createSignal,
  onCleanup,
  onMount,
  Show,
  type Component,
} from "solid-js";
import mark from "./assets/logo-mark.svg";
import { Button } from "./ui/Button";
import { ConnectionBanner } from "./features/status/ConnectionBanner";
import { Notices } from "./features/status/Notices";
import { Grid } from "./features/grid/Grid";
import { StatusBar } from "./features/status/StatusBar";
import { AddSymbol } from "./features/symbols/AddSymbol";
import {
  addSymbol,
  clearNotices,
  removeSymbol,
  retryConnection,
  startBoard,
} from "./ipc";
import { createRowStore } from "./state/rows";
import type { ConnectionView, StatusView } from "./wire";
import styles from "./App.module.css";

const FIRST_CONNECT: ConnectionView = {
  state: "connecting",
  attempt: 0,
  afterLoss: false,
};

function describe(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

const App: Component = () => {
  const [status, setStatus] = createSignal<StatusView | null>(null);
  const [lastUpdate, setLastUpdate] = createSignal<Date | null>(null);
  const [startError, setStartError] = createSignal<string | null>(null);
  // A command the page sent that failed before the daemon could report it.
  const [commandError, setCommandError] = createSignal<string | null>(null);
  // The action-error text the user dismissed; a different text shows again.
  const [dismissed, setDismissed] = createSignal<string | null>(null);
  const rowStore = createRowStore();

  let stop: (() => void) | null = null;
  let symbolField: HTMLInputElement | undefined;
  let gone = false;
  onCleanup(() => {
    gone = true;
    stop?.();
  });

  // startBoard unsubscribes both listeners itself when it fails, so a retry
  // leaves nothing from the failed attempt behind.
  const start = () => {
    setStartError(null);
    startBoard({
      status: setStatus,
      snapshot: (rows) => {
        rowStore.applySnapshot(rows);
        setLastUpdate(new Date());
      },
      delta: (delta) => {
        rowStore.applyDelta(delta);
        setLastUpdate(new Date());
      },
    }).then(
      (off) => {
        if (gone) off();
        else stop = off;
      },
      (error: unknown) => {
        setStartError(describe(error));
      },
    );
  };
  onMount(start);

  const actionError = (): string | null =>
    status()?.actionError ?? commandError();

  // The driver clears its action error on the next good command; forget the
  // dismissal then, so the same text later shows again.
  createEffect(() => {
    if (actionError() === null) setDismissed(null);
  });

  // Every command the page sends goes through here: sending one shows the
  // action-error line again, so a repeat of a dismissed error is visible.
  const send = (command: () => Promise<void>) => {
    setDismissed(null);
    command().then(
      () => {
        setCommandError(null);
      },
      (error: unknown) => {
        setCommandError(describe(error));
      },
    );
  };

  return (
    <div class={styles.shell}>
      <aside class={styles.rail}>
        <img class={styles.mark} src={mark} alt="" />
      </aside>
      <div class={styles.main}>
        <header role="banner" class={styles.header}>
          <span class={styles.product}>Datamancer</span>
          <Show when={status()}>
            {(s) => (
              <StatusBar
                status={s()}
                rowCount={rowStore.rows().length}
                lastUpdate={lastUpdate()}
              />
            )}
          </Show>
        </header>
        <Show
          when={startError()}
          fallback={
            <ConnectionBanner
              connection={status()?.connection ?? FIRST_CONNECT}
              onRetry={() => {
                send(retryConnection);
              }}
            />
          }
        >
          {(error) => (
            <p role="status" class={styles.line}>
              <span>{`The page could not read the daemon's state: ${error()}`}</span>
              <Button onClick={start}>Retry</Button>
            </p>
          )}
        </Show>
        <Show when={actionError()}>
          {(error) => (
            <Show when={error() !== dismissed()}>
              <p role="status" class={styles.line}>
                <span>{error()}</span>
                <Button
                  label="Dismiss this message"
                  onClick={() => {
                    setDismissed(error());
                  }}
                >
                  Dismiss
                </Button>
              </p>
            </Show>
          )}
        </Show>
        <Notices
          notices={status()?.notices ?? []}
          onClear={(provider) => {
            send(() => clearNotices(provider));
          }}
        />
        <AddSymbol
          providers={status()?.providers ?? []}
          connected={status()?.connection.state === "connected"}
          fieldRef={(field) => {
            symbolField = field;
          }}
          onAdd={(instrument) => {
            send(() => addSymbol(instrument));
          }}
        />
        <main class={styles.content}>
          <Show when={status()}>
            {(s) => (
              <Grid
                rows={rowStore.rows()}
                columns={s().views.arrangement.columns}
                unserved={s().unserved}
                connected={s().connection.state === "connected"}
                providers={s().providers}
                onRemove={(key) => {
                  send(() => removeSymbol(key));
                  // The row and its button go; keep the keyboard in place.
                  symbolField?.focus();
                }}
              />
            )}
          </Show>
        </main>
      </div>
    </div>
  );
};

export default App;
