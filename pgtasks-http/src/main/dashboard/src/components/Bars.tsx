import { cx } from "./ui";

/**
 * Numbers over time as a small bar chart, oldest first: one bar per slot, and a second series
 * stacked on top in the bad tone, such as runs completed and failed per hour.
 */
export function Bars({ series, over = [], labels, label, height = 32, className }: {
  series: number[];
  /** Stacked on top of the series, slot by slot. */
  over?: number[];
  /** What each slot is, for its tooltip, such as "14:00". */
  labels?: string[];
  /** What the chart shows, for screen readers. */
  label: string;
  height?: number;
  className?: string;
}) {
  const slots = series.length;
  const totals = series.map((value, index) => value + (over[index] ?? 0));
  const max = Math.max(1, ...totals);
  const width = slots * 6;
  const scale = (value: number) => (value <= 0 ? 0 : Math.max(1.5, (value / max) * (height - 1)));
  return (
    <svg className={cx("bars", className)} viewBox={`0 0 ${width} ${height}`} width={width} height={height} role="img" aria-label={label} preserveAspectRatio="none">
      <line className="bars-base" x1={0} x2={width} y1={height - 0.5} y2={height - 0.5} />
      {series.map((value, index) => {
        const under = scale(value);
        const top = scale(over[index] ?? 0);
        const x = index * 6 + 1;
        const tip = `${labels?.[index] ?? `#${index + 1}`}: ${value.toLocaleString()}${over.length ? `, ${(over[index] ?? 0).toLocaleString()} failed` : ""}`;
        return (
          <g key={index}>
            <title>{tip}</title>
            <rect className="bars-hit" x={index * 6} y={0} width={6} height={height} />
            {under ? <rect className="bars-bar" x={x} y={height - under} width={4} height={under} rx={1} /> : null}
            {top ? <rect className="bars-over" x={x} y={height - under - top} width={4} height={top} rx={1} /> : null}
          </g>
        );
      })}
    </svg>
  );
}

/** Labels for the last {@code count} hours, oldest first, ending with the current one. */
export function hourLabels(count: number, now = Date.now()): string[] {
  const hour = Math.floor(now / 3_600_000);
  return Array.from({ length: count }, (_, index) => {
    const start = new Date((hour - count + 1 + index) * 3_600_000);
    return start.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
  });
}
