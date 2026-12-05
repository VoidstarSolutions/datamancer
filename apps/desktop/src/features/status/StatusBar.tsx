import {
  createSignal,
  For,
  onCleanup,
  Show,
  type Component,
  type JSX,
} from "solid-js";
import { providerStateLabel } from "../../labels";
import { Pill, type PillTone } from "../../ui/Pill";
import type { ProviderState, StatusView } from "../../wire";
import { ModeBadge } from "./ModeBadge";
import styles from "./StatusBar.module.css";

interface Props {
  status: StatusView;
  rowCount: number;
  lastUpdate: Date | null;
}

function providerTone(state: ProviderState): PillTone {
  if (state === "connected") return "ok";
  if (state === "disabled" || state === "idle") return "muted";
  return "warn";
}

function plural(n: number, one: string, many: string): string {
  return `${String(n)} ${n === 1 ? one : many}`;
}

export const StatusBar: Component<Props> = (props) => {
  // Read the clock once a second so "updated n s ago" moves without an event.
  const [now, setNow] = createSignal(Date.now());
  const timer = setInterval(() => {
    setNow(Date.now());
  }, 1000);
  onCleanup(() => {
    clearInterval(timer);
  });

  const updated = (): string => {
    const at = props.lastUpdate;
    if (at === null) return "no updates yet";
    const secs = Math.max(0, Math.floor((now() - at.getTime()) / 1000));
    return `updated ${String(secs)} s ago`;
  };

  const daemonVersion = (): string | null =>
    props.status.connection.state === "connected"
      ? props.status.connection.daemonVersion
      : null;

  const item = (text: () => string): JSX.Element => (
    <span class={styles.item}>{text()}</span>
  );

  return (
    <div class={styles.bar}>
      <div class={styles.line}>
        <ModeBadge mode={props.status.mode} />
        <Show when={daemonVersion()}>
          {(version) => item(() => `daemon ${version()}`)}
        </Show>
        {item(() =>
          plural(props.status.providers.length, "provider", "providers"),
        )}
        {item(() => plural(props.rowCount, "row", "rows"))}
        {item(updated)}
        <ul class={styles.providers}>
          <For each={props.status.providers}>
            {(p) => (
              <li>
                <Pill
                  tone={providerTone(p.state)}
                  title={p.detail ?? undefined}
                >
                  {`${p.provider} ${providerStateLabel(p.state)}`}
                  <Show when={p.detail}>
                    {(detail) => (
                      <span class={styles.detail}>{`(${detail()})`}</span>
                    )}
                  </Show>
                </Pill>
              </li>
            )}
          </For>
        </ul>
      </div>
      <Show when={props.status.viewsError}>
        {(error) => (
          <p role="status" class={styles.viewsError}>
            {`Saved views could not be read (${error()}). Changes are kept until the app closes and are not saved.`}
          </p>
        )}
      </Show>
      <Show when={props.status.saveError}>
        {(error) => (
          <p role="status" class={styles.viewsError}>
            {`Saved views could not be written (${error()}). Changes are kept until the app closes; the next change tries again.`}
          </p>
        )}
      </Show>
    </div>
  );
};
