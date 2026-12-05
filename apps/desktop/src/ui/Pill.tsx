import type { Component, JSX } from "solid-js";
import { cx } from "./cx";
import styles from "./Pill.module.css";

export type PillTone = "ok" | "warn" | "muted";

interface PillProps {
  tone?: PillTone;
  title?: string;
  children: JSX.Element;
}

export const Pill: Component<PillProps> = (props) => (
  <span
    class={cx(styles.pill, props.tone && styles[props.tone])}
    title={props.title}
  >
    {props.children}
  </span>
);
