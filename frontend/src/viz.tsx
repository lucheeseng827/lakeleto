// viz — the web app's pictures, drawn as SVG by hand. No chart library: the app is embedded in the
// binary and counted against its size budget, and a bar is a rectangle. A column's distribution in
// Profile is drawn here; the scale and bar primitives are what the chart view builds on.
import type { CSSProperties } from "react";
import type { Bin, ProfileColumn, ValueCount } from "./api";

const fmt = (n: number) => n.toLocaleString();

/** `n` as a share of `of`, to a whole percent, or to a tenth under 10%. */
export const share = (n: number, of: number): string => {
  if (of <= 0) return "";
  const p = (n / of) * 100;
  // Decide on the rounded value, so 9.98% reads as 10%, like its neighbours, not as 10.0%.
  const tenth = Math.round(p * 10) / 10;
  return tenth >= 10 ? `${Math.round(p)}%` : `${tenth.toFixed(1)}%`;
};

/** A bin's range as it reads: `lo – hi`, or the one value a single-value bin holds. */
export const binLabel = (b: Bin): string => (b.lo === b.hi ? b.lo : `${b.lo} – ${b.hi}`);

/** `values` scaled to `size` pixels against their largest; a non-zero value is at least 1px, so a
 *  small count still shows. */
export function scaleTo(values: number[], size: number): number[] {
  const max = Math.max(0, ...values);
  if (max <= 0) return values.map(() => 0);
  return values.map((v) => (v <= 0 ? 0 : Math.max(1, (v / max) * size)));
}

/** How many values a column's distribution is over: the server's count of its non-null values,
 *  or, from a server that predates it, the rows scanned less the nulls. */
export const nonNull = (c: ProfileColumn, scanned: number): number => c.values ?? Math.max(0, scanned - c.null_count);

/** A histogram in a table cell: one bar per bin, each titled with its range and count. */
export function MiniHistogram({ bins, width = 120, height = 22 }: { bins: Bin[]; width?: number; height?: number }) {
  const w = width / bins.length;
  const hs = scaleTo(bins.map((b) => b.count), height - 1);
  return (
    <svg width={width} height={height} role="img" aria-label={`histogram of ${bins.length} bins`} style={{ display: "block" }}>
      {bins.map((b, i) => (
        <rect key={i} x={i * w} y={height - 1 - hs[i]} width={Math.max(1, w - (w > 3 ? 1 : 0))} height={hs[i]} fill="var(--accent)">
          <title>{`${binLabel(b)}: ${fmt(b.count)}`}</title>
        </rect>
      ))}
      <line x1={0} x2={width} y1={height - 0.5} y2={height - 0.5} stroke="var(--line)" />
    </svg>
  );
}

/** Top values in a table cell: one bar split by the most frequent values' shares of the column,
 *  the rest left as the track, and the most frequent value named beside it. */
export function MiniTop({ values, total, width = 90 }: { values: ValueCount[]; total: number; width?: number }) {
  let x = 0;
  const parts = values.map((v, i) => {
    const w = total > 0 ? (v.count / total) * width : 0;
    const part = { x, w, v, i };
    x += w;
    return part;
  });
  const top = values[0];
  return (
    <span style={{ display: "inline-flex", alignItems: "center", gap: 8 }}>
      <svg width={width} height={10} role="img" aria-label={`${values.length} most frequent values`} style={{ display: "block", flex: "0 0 auto" }}>
        <rect x={0} y={0} width={width} height={10} fill="var(--line)" />
        {parts.map((p) => (
          // Each value a step lighter than the one before, so neighbours stay apart.
          <rect key={p.i} x={p.x} y={0} width={Math.max(0.5, p.w - (p.w > 2 ? 1 : 0))} height={10} fill="var(--accent)" opacity={Math.max(0.3, 1 - p.i * 0.08)}>
            <title>{`${p.v.value}: ${fmt(p.v.count)} (${share(p.v.count, total)})`}</title>
          </rect>
        ))}
      </svg>
      {top && <span style={{ color: "var(--muted)", maxWidth: 160, overflow: "hidden", textOverflow: "ellipsis" }} title={top.value}>{top.value} · {share(top.count, total)}</span>}
    </span>
  );
}

/** A column's distribution in a table cell, or nothing for a column that has none. */
export function MiniDistribution({ column, scanned }: { column: ProfileColumn; scanned: number }) {
  if (column.histogram?.length) return <MiniHistogram bins={column.histogram} />;
  if (column.top_values?.length) return <MiniTop values={column.top_values} total={nonNull(column, scanned)} />;
  return null;
}

const caption: CSSProperties = { color: "var(--muted)", fontSize: "var(--text-12)", marginTop: 6 };

/** A histogram drawn large: bars with their count's axis, the range's ends and middle under them,
 *  and every bin's range and count on hover. */
export function HistogramDetail({ bins, total, width = 560, height = 170, color = "var(--accent)" }: { bins: Bin[]; total: number; width?: number; height?: number; color?: string }) {
  const left = 52, bottom = 22, top = 8;
  const plotW = width - left - 8, plotH = height - bottom - top;
  const w = plotW / bins.length;
  const counts = bins.map((b) => b.count);
  const max = Math.max(0, ...counts);
  const hs = scaleTo(counts, plotH);
  // The x axis names the range's ends, and its middle edge when there are enough bins to need it.
  const ticks = [0, ...(bins.length >= 4 ? [Math.round(bins.length / 2)] : []), bins.length];
  const edge = (i: number) => (i === bins.length ? bins[bins.length - 1].hi : bins[i].lo);
  const binned = counts.reduce((a, b) => a + b, 0);
  return (
    <div>
      <svg width={width} height={height} role="img" aria-label={`histogram: ${bins.length} bins from ${bins[0].lo} to ${bins[bins.length - 1].hi}`} style={{ display: "block", fontFamily: "var(--font-mono)", fontSize: 10 }}>
        <text x={left - 6} y={top + 8} textAnchor="end" fill="var(--muted)">{fmt(max)}</text>
        <text x={left - 6} y={top + plotH} textAnchor="end" fill="var(--muted)">0</text>
        {bins.map((b, i) => (
          <rect key={i} x={left + i * w} y={top + plotH - hs[i]} width={Math.max(1, w - (w > 4 ? 2 : 0))} height={hs[i]} fill={color}>
            <title>{`${binLabel(b)}: ${fmt(b.count)} (${share(b.count, total)})`}</title>
          </rect>
        ))}
        <line x1={left} x2={left + plotW} y1={top + plotH + 0.5} y2={top + plotH + 0.5} stroke="var(--line)" />
        {ticks.map((t, k) => (
          <text key={t} x={left + t * w} y={height - 6} fill="var(--muted)"
            textAnchor={k === 0 ? "start" : k === ticks.length - 1 ? "end" : "middle"}>{edge(t)}</text>
        ))}
      </svg>
      <div style={caption}>
        {bins.length} bin{bins.length === 1 ? "" : "s"} over {fmt(binned)} value{binned === 1 ? "" : "s"}
        {binned < total ? ` · ${fmt(total - binned)} NaN or infinite, in no bin` : ""} · hover a bar for its range
      </div>
    </div>
  );
}

/** Top values drawn large: each with its count, its share of the column's values, and a bar; the
 *  rest summed under them. */
export function TopValuesDetail({ values, total, capped }: { values: ValueCount[]; total: number; capped: boolean }) {
  const listed = values.reduce((a, v) => a + v.count, 0);
  const widths = scaleTo(values.map((v) => v.count), 220);
  const row: CSSProperties = { display: "grid", gridTemplateColumns: "minmax(120px, 260px) 220px 90px 56px", gap: 10, alignItems: "center", padding: "2px 0" };
  const text: CSSProperties = { overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" };
  return (
    <div style={{ fontFamily: "var(--font-mono)", fontSize: "var(--text-sm)" }}>
      {values.map((v, i) => (
        <div key={i} style={row}>
          <span style={text} title={v.value}>{v.value}</span>
          <span style={{ height: 10, background: "var(--line)" }}><span style={{ display: "block", height: 10, width: widths[i], background: "var(--accent)" }} /></span>
          <span style={{ textAlign: "right" }}>{fmt(v.count)}</span>
          <span style={{ textAlign: "right", color: "var(--muted)" }}>{share(v.count, total)}</span>
        </div>
      ))}
      {total > listed && (
        <div style={{ ...row, color: "var(--muted)" }}>
          <span style={text}>other values</span><span />
          <span style={{ textAlign: "right" }}>{fmt(total - listed)}</span>
          <span style={{ textAlign: "right" }}>{share(total - listed, total)}</span>
        </div>
      )}
      <div style={caption}>
        Most frequent of {fmt(total)} value{total === 1 ? "" : "s"}
        {capped ? " · counted among the values seen before the distinct-value cap (distinct shows +), so a value first seen after it is not listed" : ""}
      </div>
    </div>
  );
}

/** A column's distribution drawn large, or a line saying why there is none. */
export function DistributionDetail({ column, scanned }: { column: ProfileColumn; scanned: number }) {
  const total = nonNull(column, scanned);
  if (column.histogram?.length) return <HistogramDetail bins={column.histogram} total={total} />;
  if (column.top_values?.length) return <TopValuesDetail values={column.top_values} total={total} capped={column.distinct_capped} />;
  return (
    <div style={caption}>
      {scanned === 0 ? "A footer-statistics profile reads no values, so it has no distribution."
        : total === 0 ? "No value to draw: every scanned row is null."
          : "Only numeric, date and time columns get a histogram, and text and boolean columns their most frequent values."}
    </div>
  );
}
