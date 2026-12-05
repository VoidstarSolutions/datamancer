import type { Component } from "solid-js";
import { modeLabel } from "../../labels";
import type { ModeView } from "../../wire";
import { cx } from "../../ui/cx";
import styles from "./ModeBadge.module.css";

const NOT_REPORTED_HINT = "This daemon does not report paper or live.";

function modeClass(mode: ModeView): string | undefined {
  if (mode === "paper") return styles.paper;
  if (mode === "live") return styles.live;
  return styles.notReported;
}

export const ModeBadge: Component<{ mode: ModeView }> = (props) => (
  <span
    class={cx(styles.badge, modeClass(props.mode))}
    title={props.mode === "not_reported" ? NOT_REPORTED_HINT : undefined}
  >
    {modeLabel(props.mode)}
  </span>
);
