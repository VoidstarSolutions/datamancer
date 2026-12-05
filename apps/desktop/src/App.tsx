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
import { StatusBar } from "./features/status/StatusBar";
import { clearNotices, retryConnection, startBoard } from "./ipc";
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

  onMount(() => {
    let stop: (() => void) | null = null;
    let gone = false;
    onCleanup(() => {
      gone = true;
      stop?.();
    });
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
  });

  const actionError = (): string | null =>
    status()?.actionError ?? commandError();

  // The driver clears its action error on the next good command; forget the
  // dismissal then, so the same text later shows again.
  createEffect(() => {
    if (actionError() === null) setDismissed(null);
  });

  const run = (command: Promise<void>) => {
    command.then(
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
        <ConnectionBanner
          connection={status()?.connection ?? FIRST_CONNECT}
          onRetry={() => {
            run(retryConnection());
          }}
        />
        <Show when={startError()}>
          {(error) => (
            <p role="status" class={styles.line}>
              {`The page could not read the daemon's state: ${error()}`}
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
            run(clearNotices(provider));
          }}
        />
        {/* Task 13 puts the add-symbol control here. */}
        <div data-place="add-symbol" />
        {/* Task 12 puts the grid here, fed by rowStore.rows(). */}
        <main class={styles.content} data-place="grid" />
      </div>
    </div>
  );
};

export default App;
