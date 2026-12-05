import { describe, expect, it } from "vitest";
import { visibleRange } from "./virtual";

describe("visibleRange", () => {
  it("covers the viewport and the overscan at the top", () => {
    expect(visibleRange(0, 400, 24, 1000, 10)).toEqual({ start: 0, end: 27 });
  });

  it("clamps to the row count at the bottom", () => {
    expect(visibleRange(24_000, 400, 24, 1000, 10)).toEqual({
      start: 990,
      end: 1000,
    });
  });

  it("is empty without rows", () => {
    expect(visibleRange(0, 400, 24, 0, 10)).toEqual({ start: 0, end: 0 });
    expect(visibleRange(5_000, 400, 24, 0, 10)).toEqual({ start: 0, end: 0 });
  });
});
