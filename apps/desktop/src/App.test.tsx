import { render, screen } from "@solidjs/testing-library";
import { describe, expect, it } from "vitest";
import App from "./App";

describe("App", () => {
  it("names the product", () => {
    render(() => <App />);
    expect(screen.getByRole("banner")).toHaveTextContent("Datamancer");
  });
});
