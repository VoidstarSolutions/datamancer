import type { Component } from "solid-js";
import mark from "./assets/logo-mark.svg";
import styles from "./App.module.css";

const App: Component = () => (
  <div class={styles.shell}>
    <aside class={styles.rail}>
      <img class={styles.mark} src={mark} alt="" />
    </aside>
    <div class={styles.main}>
      <header role="banner" class={styles.header}>
        Datamancer
      </header>
    </div>
  </div>
);

export default App;
