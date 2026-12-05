// Exact decimal helpers. Values arrive as strings and are never passed
// through Number or parseFloat.

const DECIMAL = /^-?\d+(\.\d+)?$/;

export function isDecimal(text: string): boolean {
  return DECIMAL.test(text);
}

// Splits a validated decimal's unsigned text at the point.
function split(unsigned: string): [string, string] {
  const at = unsigned.indexOf(".");
  return at < 0
    ? [unsigned, ""]
    : [unsigned.slice(0, at), unsigned.slice(at + 1)];
}

interface Parts {
  negative: boolean;
  whole: string;
  frac: string;
}

function parts(text: string): Parts {
  if (!isDecimal(text)) {
    throw new TypeError(`not a plain decimal: ${JSON.stringify(text)}`);
  }
  const negative = text.startsWith("-");
  const [w, f] = split(negative ? text.slice(1) : text);
  const whole = w.replace(/^0+(?=\d)/, "");
  const frac = f.replace(/0+$/, "");
  const zero = whole === "0" && frac === "";
  return { negative: negative && !zero, whole, frac };
}

function compareMagnitude(a: Parts, b: Parts): number {
  if (a.whole.length !== b.whole.length) {
    return a.whole.length < b.whole.length ? -1 : 1;
  }
  if (a.whole !== b.whole) return a.whole < b.whole ? -1 : 1;
  const width = Math.max(a.frac.length, b.frac.length);
  const fa = a.frac.padEnd(width, "0");
  const fb = b.frac.padEnd(width, "0");
  if (fa === fb) return 0;
  return fa < fb ? -1 : 1;
}

/** Exact comparison of two plain decimal strings; negative, zero or positive. */
export function compareDecimal(a: string, b: string): number {
  const pa = parts(a);
  const pb = parts(b);
  if (pa.negative !== pb.negative) return pa.negative ? -1 : 1;
  const magnitude = compareMagnitude(pa, pb);
  return pa.negative && magnitude !== 0 ? -magnitude : magnitude;
}

function group(whole: string): string {
  return whole.replace(/\B(?=(\d{3})+$)/g, ",");
}

/** Thousands separators on the integer part; the fraction is kept as sent. */
export function formatPrice(s: string | null): string {
  if (s === null) return "-";
  if (!isDecimal(s)) return s;
  const negative = s.startsWith("-");
  const [w, f] = split(negative ? s.slice(1) : s);
  return `${negative ? "-" : ""}${group(w)}${f === "" ? "" : `.${f}`}`;
}

const KILO = 1_000n;
const MEGA = 1_000_000n;
const GIGA = 1_000_000_000n;
const UNITS = [
  { suffix: "K", size: KILO },
  { suffix: "M", size: MEGA },
  { suffix: "B", size: GIGA },
] as const;

function abbreviate(whole: bigint, index: 0 | 1 | 2): string {
  const unit = UNITS[index];
  const tenths = (whole * 10n + unit.size / 2n) / unit.size;
  if (tenths >= 10_000n && index < 2) {
    return abbreviate(whole, index === 0 ? 1 : 2);
  }
  const text = tenths.toString();
  return `${group(text.slice(0, -1))}.${text.slice(-1)}${unit.suffix}`;
}

/**
 * Display-only abbreviation: below 10 000 the value is shown in full, above
 * it as K, M or B with one decimal. The integer part is held as a BigInt, so
 * no float error can enter however large the volume is.
 */
export function formatVolume(s: string | null): string {
  if (s === null) return "-";
  if (!isDecimal(s) || s.startsWith("-")) return formatPrice(s);
  const whole = BigInt(split(s)[0]);
  if (whole < 10_000n) return formatPrice(s);
  return abbreviate(whole, whole >= GIGA ? 2 : whole >= MEGA ? 1 : 0);
}
