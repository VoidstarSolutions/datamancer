/**
 * The rows to draw for a scroll position: those in view plus `overscan` on
 * each side, as a half-open range `[start, end)` clamped to `count` rows.
 */
export function visibleRange(
  scrollTop: number,
  viewport: number,
  rowHeight: number,
  count: number,
  overscan: number,
): { start: number; end: number } {
  const end = Math.min(
    count,
    Math.ceil((scrollTop + viewport) / rowHeight) + overscan,
  );
  const start = Math.max(0, Math.floor(scrollTop / rowHeight) - overscan);
  return { start: Math.min(start, end), end: Math.max(end, 0) };
}
