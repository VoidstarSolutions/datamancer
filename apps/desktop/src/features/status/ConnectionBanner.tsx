import { Show, type Component } from "solid-js";
import { cx } from "../../ui/cx";
import { Button } from "../../ui/Button";
import { connectionText } from "../../labels";
import type { ConnectionView } from "../../wire";
import styles from "./ConnectionBanner.module.css";

interface Props {
  connection: ConnectionView;
  onRetry: () => void;
}

/** Shown while the page is not connected; a connected daemon has no banner. */
export const ConnectionBanner: Component<Props> = (props) => (
  <Show when={props.connection.state !== "connected"}>
    <div
      role="alert"
      class={cx(
        styles.banner,
        props.connection.state === "refused" && styles.refused,
      )}
    >
      <span>{connectionText(props.connection)}</span>
      <Show when={props.connection.state === "waiting"}>
        <Button onClick={props.onRetry}>Retry now</Button>
      </Show>
      <Show when={props.connection.state === "refused"}>
        <Button onClick={props.onRetry}>Retry</Button>
      </Show>
    </div>
  </Show>
);
