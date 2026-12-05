import type { Component, JSX } from "solid-js";
import styles from "./Button.module.css";

interface ButtonProps {
  onClick: () => void;
  children: JSX.Element;
  label?: string;
  disabled?: boolean;
  /** The id of the element that says why the button is disabled. */
  describedBy?: string;
}

/**
 * A real button. The macOS webview does not focus a button on click, so the
 * click handler focuses it itself; Enter and Space are the native ones.
 * A disabled button never runs its handler; the caller shows the reason.
 */
export const Button: Component<ButtonProps> = (props) => (
  <button
    type="button"
    class={styles.button}
    aria-label={props.label}
    aria-describedby={props.describedBy}
    disabled={props.disabled}
    onClick={(event) => {
      event.currentTarget.focus();
      props.onClick();
    }}
  >
    {props.children}
  </button>
);
