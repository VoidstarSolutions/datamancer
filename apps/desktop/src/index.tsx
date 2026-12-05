import { render } from "solid-js/web";
import App from "./App";
import { installHints } from "./ui/hints";
import "./styles/tokens.css";
import "./styles/global.css";

const root = document.getElementById("root");
if (!root) {
  throw new Error("index.html has no #root element");
}
installHints(document);
render(() => <App />, root);
