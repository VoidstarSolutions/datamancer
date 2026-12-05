import { For, Show, type Component } from "solid-js";
import { Button } from "../../ui/Button";
import type { NoticeView } from "../../wire";
import styles from "./Notices.module.css";

interface Props {
  notices: NoticeView[];
  onClear: (provider: string) => void;
}

export const Notices: Component<Props> = (props) => (
  <Show when={props.notices.length > 0}>
    <ul class={styles.notices}>
      <For each={props.notices}>
        {(notice) => (
          <li class={styles.notice}>
            <span class={styles.provider}>{notice.provider}</span>
            <span class={styles.message}>{notice.message}</span>
            <Button
              label={`Clear notices from ${notice.provider}`}
              onClick={() => {
                props.onClear(notice.provider);
              }}
            >
              Clear
            </Button>
          </li>
        )}
      </For>
    </ul>
  </Show>
);
