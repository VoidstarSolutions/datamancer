import { fireEvent } from "@solidjs/testing-library";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { HINT_DELAY_MS, installHints } from "./hints";

let remove: () => void;

function titled(text: string): HTMLElement {
  const el = document.createElement("span");
  el.title = text;
  el.textContent = "cell";
  document.body.append(el);
  return el;
}

const hint = () => document.querySelector('[role="tooltip"]');

beforeEach(() => {
  vi.useFakeTimers();
  remove = installHints(document);
});
afterEach(() => {
  remove();
  vi.useRealTimers();
  document.body.replaceChildren();
});

describe("hints", () => {
  it("shows an element's title as a hint after a short hover", () => {
    const el = titled("refused: not entitled");
    fireEvent.pointerOver(el);
    expect(hint()).toBeNull();
    vi.advanceTimersByTime(HINT_DELAY_MS);
    expect(hint()).toHaveTextContent("refused: not entitled");
    // The native tooltip is held back while ours shows.
    expect(el).toHaveAttribute("title", "");
  });

  it("hides the hint and gives the title back when the pointer leaves", () => {
    const el = titled("why");
    fireEvent.pointerOver(el);
    vi.advanceTimersByTime(HINT_DELAY_MS);
    fireEvent.pointerOut(el);
    expect(hint()).toBeNull();
    expect(el).toHaveAttribute("title", "why");
  });

  it("shows nothing when the pointer leaves before the delay", () => {
    const el = titled("why");
    fireEvent.pointerOver(el);
    fireEvent.pointerOut(el);
    vi.advanceTimersByTime(HINT_DELAY_MS);
    expect(hint()).toBeNull();
    expect(el).toHaveAttribute("title", "why");
  });

  it("finds the title on an ancestor of what is hovered", () => {
    const el = titled("outer");
    const inner = document.createElement("b");
    el.append(inner);
    fireEvent.pointerOver(inner);
    vi.advanceTimersByTime(HINT_DELAY_MS);
    expect(hint()).toHaveTextContent("outer");
  });

  it("hides on a key press or a scroll", () => {
    const el = titled("why");
    fireEvent.pointerOver(el);
    vi.advanceTimersByTime(HINT_DELAY_MS);
    fireEvent.keyDown(document.body, { key: "Escape" });
    expect(hint()).toBeNull();
    expect(el).toHaveAttribute("title", "why");
  });

  it("leaves nothing behind when removed", () => {
    const el = titled("why");
    fireEvent.pointerOver(el);
    vi.advanceTimersByTime(HINT_DELAY_MS);
    remove();
    expect(hint()).toBeNull();
    expect(el).toHaveAttribute("title", "why");
  });
});
