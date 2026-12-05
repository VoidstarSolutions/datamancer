import { describe, expect, it } from "vitest";
import {
  compareDecimal,
  formatPrice,
  formatVolume,
  isDecimal,
} from "./decimal";

describe("compareDecimal", () => {
  it("is exact beyond float range", () => {
    expect(
      compareDecimal("9007199254740993", "9007199254740992"),
    ).toBeGreaterThan(0);
    expect(compareDecimal("0.1", "0.02")).toBeGreaterThan(0);
    expect(compareDecimal("231.40", "231.4")).toBe(0);
    expect(compareDecimal("-1", "-0.5")).toBeLessThan(0);
    expect(compareDecimal("-0.000000005", "0")).toBeLessThan(0);
  });

  it("ignores leading zeros and trailing fraction zeros", () => {
    expect(compareDecimal("007", "7")).toBe(0);
    expect(compareDecimal("0.50", "00.5")).toBe(0);
    expect(compareDecimal("10", "9")).toBeGreaterThan(0);
  });

  it("treats -0 as 0", () => {
    expect(compareDecimal("-0", "0")).toBe(0);
    expect(compareDecimal("-0.000", "0")).toBe(0);
    expect(compareDecimal("-0", "0.000000001")).toBeLessThan(0);
  });

  it("handles different fraction lengths", () => {
    expect(compareDecimal("1.0000000001", "1.000000000")).toBeGreaterThan(0);
    expect(compareDecimal("1.5", "1.25")).toBeGreaterThan(0);
  });

  it("orders negatives by magnitude and sign", () => {
    expect(compareDecimal("-2", "-10")).toBeGreaterThan(0);
    expect(compareDecimal("-0.5", "-0.25")).toBeLessThan(0);
    expect(compareDecimal("-5", "3")).toBeLessThan(0);
    expect(compareDecimal("3", "-5")).toBeGreaterThan(0);
    expect(compareDecimal("-1.10", "-1.1")).toBe(0);
  });

  it("rejects text that is not a plain decimal", () => {
    expect(() => compareDecimal("1e5", "1")).toThrow(TypeError);
  });
});

describe("isDecimal", () => {
  it("accepts plain decimals only", () => {
    expect(isDecimal("1e5")).toBe(false);
    expect(isDecimal("")).toBe(false);
    expect(isDecimal(".5")).toBe(false);
    expect(isDecimal("5.")).toBe(false);
    expect(isDecimal("+5")).toBe(false);
    expect(isDecimal("-0.25")).toBe(true);
    expect(isDecimal("007")).toBe(true);
  });
});

describe("formatPrice", () => {
  it("groups thousands and never rounds", () => {
    expect(formatPrice("97120.5")).toBe("97,120.5");
    expect(formatPrice(null)).toBe("-");
    expect(formatPrice("1234567.123456789012")).toBe("1,234,567.123456789012");
    expect(formatPrice("-1234.50")).toBe("-1,234.50");
    expect(formatPrice("0.000000005")).toBe("0.000000005");
    expect(formatPrice("123")).toBe("123");
  });
});

describe("formatVolume", () => {
  it("abbreviates large values", () => {
    expect(formatVolume("61400000")).toBe("61.4M");
    expect(formatVolume("18234567")).toBe("18.2M");
    expect(formatVolume("1200000000")).toBe("1.2B");
    expect(formatVolume("12345678901234567890")).toBe("12,345,678,901.2B");
    expect(formatVolume("250000")).toBe("250.0K");
  });

  it("promotes a unit when rounding reaches the next", () => {
    expect(formatVolume("999960")).toBe("1.0M");
  });

  it("is plain below 10 000 and dash for null", () => {
    expect(formatVolume("9999")).toBe("9,999");
    expect(formatVolume("12.5")).toBe("12.5");
    expect(formatVolume(null)).toBe("-");
  });
});
