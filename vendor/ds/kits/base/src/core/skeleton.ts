import type { SkeletonShape } from "../skeleton.variants";

/** How many rows a repeating silhouette draws, or `fill` for as many as its space holds. */
export type SkeletonRows = number | "fill";

/** One loading drawing: the height it reserves in Density steps, and its passive markup. */
export interface SkeletonDrawing {
  /** Grid tracks that reserve the natural height; a round chart is square and has none. */
  tracks?: string;
  markup: string;
}

// Rows a filling silhouette reserves before it is measured, and draws in all.
// The rest is clipped, so filling needs no second render when the space grows.
const FILL_RESERVED = 8;
const FILL_DRAWN = 64;

function count(value: number, name: string, max: number): number {
  if (!Number.isInteger(value) || value < 1 || value > max) {
    throw new RangeError(`Skeleton ${name} must be an integer from 1 to ${max}`);
  }
  return value;
}

/** Validates counts before allocating a drawing in either native renderer. */
export function skeletonCounts(rows: SkeletonRows = 5, columns = 4) {
  return { rows: rows === "fill" ? rows : count(rows, "rows", 20), columns: count(columns, "columns", 12) };
}

const MD = "var(--reddb-spatial-control-height-md)";
const LG = "var(--reddb-spatial-control-height-lg)";

// Marks are plain empty elements: `i` is a line of text, `u` a finer one, `b` a
// block and `em` a disc. Lines keep a text line's thickness and a disc stays
// round at any width; only a line's length follows its container, up to a cap.
const MARKS = [
  "[&_i]:h-[calc(var(--reddb-spatial-control-height-3xs)*0.625)] [&_i]:shrink-0 [&_i]:rounded-sm [&_i]:bg-muted",
  "[&_u]:h-[calc(var(--reddb-spatial-control-height-3xs)*0.5)] [&_u]:shrink-0 [&_u]:rounded-sm [&_u]:bg-muted",
  "[&_b]:shrink-0 [&_b]:bg-muted [&_em]:shrink-0 [&_em]:rounded-full [&_em]:bg-muted",
].join(" ");
const ROWS = "[&>span]:flex [&>span]:min-w-0 [&>span]:shrink-0 [&>span]:items-center [&>span]:border-b [&>span]:border-muted";

const PLOT = {
  list: `flex h-full flex-col ${MARKS} ${ROWS} [&>span]:h-[var(--reddb-spatial-control-height-lg)] [&>span]:gap-[var(--reddb-spatial-gap-lg)]`,
  table: `flex h-full flex-col ${MARKS} ${ROWS} [&>span]:h-[var(--reddb-spatial-control-height-md)] [&>span]:gap-[var(--reddb-spatial-inset-md)]`,
  heatmap: `grid h-full auto-rows-fr gap-[var(--reddb-spatial-gap-sm)] ${MARKS} [&_b]:rounded-sm`,
  kpi: `flex h-full max-h-[calc(var(--reddb-spatial-control-height-md)*5)] flex-col justify-evenly ${MARKS}`,
  card: `flex h-full flex-col gap-[var(--reddb-spatial-gap-lg)] ${MARKS}`,
  document: `flex h-full flex-col gap-[var(--reddb-spatial-layout-gap-sm)] ${MARKS}`,
  bar: `flex h-full flex-col ${MARKS}`,
  detail: `flex h-full flex-col gap-[var(--reddb-spatial-layout-gap-sm)] ${MARKS}`,
} as const;

// Uneven lengths read as text; each has a cap, so a wide page never draws a slab.
const NAMES = ["w-[min(58%,17rem)]", "w-[min(44%,13rem)]", "w-[min(66%,20rem)]", "w-[min(50%,15rem)]", "w-[min(38%,11rem)]"] as const;
const NOTES = ["w-[min(36%,10rem)]", "w-[min(28%,8rem)]", "w-[min(46%,13rem)]", "w-[min(32%,9rem)]", "w-[min(26%,7rem)]"] as const;
const CELLS = ["w-[min(72%,9rem)]", "w-[min(52%,6rem)]", "w-[min(84%,11rem)]", "w-[min(60%,7.5rem)]", "w-[min(44%,5rem)]"] as const;
const HEADS = ["w-[min(48%,5rem)]", "w-[min(60%,4rem)]", "w-[min(72%,6rem)]", "w-[min(54%,4.5rem)]"] as const;
const PROSE = ["w-full", "w-[94%]", "w-[98%]", "w-[91%]"] as const;
const ENDS = ["w-[58%]", "w-[42%]", "w-[70%]"] as const;
const BARS = ["w-[62%]", "w-[86%]", "w-[72%]", "w-[96%]", "w-[54%]", "w-[80%]"] as const;
// A neutral wash of intensities: it says heatmap, never a measured value.
const HEAT = ["", "opacity-60", "opacity-30", "opacity-80", "opacity-45"] as const;
const COLUMNS = ["", ...Array.from({ length: 12 }, (_, index) => `grid-cols-${index + 1}`)];
// Tailwind reads these names from source: grid-cols-1 grid-cols-2 grid-cols-3 grid-cols-4
// grid-cols-5 grid-cols-6 grid-cols-7 grid-cols-8 grid-cols-9 grid-cols-10 grid-cols-11 grid-cols-12

const pick = <T>(from: readonly T[], index: number): T => from[index % from.length]!;
const repeat = (length: number, draw: (index: number) => string) => Array.from({ length }, (_, index) => draw(index)).join("");
const element = (tag: string, classes: string, body = "", part = "") =>
  `<${tag}${classes && ` class="${classes}"`}${part && ` data-skeleton-part="${part}"`}>${body}</${tag}>`;
const line = (classes: string, part?: string) => element("i", classes, "", part);
const fine = (classes: string, part?: string) => element("u", classes, "", part);
const block = (classes: string, part?: string) => element("b", classes, "", part);
const plot = (shape: keyof typeof PLOT, body: string, extra = "") => element("div", PLOT[shape] + extra, body);

const listRow = (row: number) => element("span", "", element("em", "size-[var(--reddb-spatial-control-height-sm)]")
  + element("span", "grid min-w-0 flex-1 gap-[var(--reddb-spatial-gap-sm)]", line(pick(NAMES, row)) + fine(pick(NOTES, row)))
  + fine("w-12 @max-3xs:hidden"));

// The first column names the row and takes more room. Columns that would shrink
// below a readable width leave, as a real table scrolls them out of view.
const COLUMN = ["flex-[1.6]", "flex-1", "flex-1 @max-2xs:hidden", "flex-1 @max-sm:hidden", "flex-1 @max-md:hidden", "flex-1 @max-lg:hidden"] as const;
const tableRow = (columns: number, content: (column: number) => string) => element("span", "", repeat(columns, column =>
  element("span", `flex min-w-0 ${COLUMN[column] ?? "flex-1 @max-2xl:hidden"}`, content(column))));

const paragraph = (lines: number, index: number) => element("div", "shrink-0", repeat(lines, row =>
  element("span", "flex h-[var(--reddb-spatial-control-height-sm)] items-center", line(row === lines - 1 ? pick(ENDS, index) : pick(PROSE, index + row)))));

const CARD = "grid min-w-0 flex-1 content-center gap-[var(--reddb-spatial-gap-lg)] rounded-lg border border-muted p-[var(--reddb-spatial-inset-md)]";
const card = (index: number) => element("div", `${CARD} ${["", "@max-sm:hidden", "@max-xl:hidden"][index]}`,
  fine(pick(NOTES, index)) + block(`h-[var(--reddb-spatial-control-height-2xs)] rounded-sm ${pick(CELLS, index)}`));
const fact = (index: number) => element("span", "flex h-[var(--reddb-spatial-control-height-lg)] items-center gap-[var(--reddb-spatial-inset-md)] border-b border-muted",
  element("span", "w-1/3 max-w-48", fine(`block ${pick(CELLS, index + 1)}`)) + element("span", "min-w-0 flex-1", line(`block ${pick(NAMES, index + 2)}`)));

// Charts place their marks by percentage and size them in pixels, without a
// stretched view box: a wide plot spreads its dots, it never flattens them.
const INK = "var(--reddb-color-muted)";
const FILL = { fill: INK };
const LINE = { fill: "none", stroke: INK, strokeWidth: 2 };
const draws = (tag: string, values: Record<string, string | number>) => `<${tag}${Object.entries(values)
  .map(([name, value]) => ` ${/^(stroke|vector)/.test(name) ? name.replace(/[A-Z]/g, letter => `-${letter.toLowerCase()}`) : name}="${value}"`).join("")}></${tag}>`;
const box = (x: number, y: number, width: number, height: number) =>
  draws("rect", { x: `${+x.toFixed(2)}%`, y: `${+y.toFixed(2)}%`, width: `${+width.toFixed(2)}%`, height: `${+height.toFixed(2)}%`, rx: 3, ...FILL });
const svg = (body: string, view = "") =>
  `<svg data-skeleton-svg aria-hidden="true" focusable="false"${view} class="block h-full w-full overflow-visible">${body}</svg>`;
// Only a curve stretches, and its stroke keeps one width.
const curve = (d: string, paint: Record<string, string | number> = { ...LINE, strokeWidth: 3, strokeLinecap: "round" }) =>
  `<svg data-skeleton-svg width="100%" height="100%" viewBox="0 0 100 100" preserveAspectRatio="none">${draws("path", { d, vectorEffect: "non-scaling-stroke", ...paint })}</svg>`;
/** A plot over its axis labels, which leave when the box is too short for them, as in a sparkline. */
const axes = (plotted: string, labels = repeat(4, () => fine("w-8"))) => element("div", `flex h-full flex-col gap-[var(--reddb-spatial-gap-md)] ${MARKS}`,
  element("div", "min-h-0 flex-1", svg(plotted)) + element("div", "flex shrink-0 justify-between [@container_(max-height:6rem)]:hidden", labels));

const HEIGHTS = [44, 62, 53, 78, 58, 70, 88, 66, 50, 74, 92, 80] as const;
const TREND = "M0 72C8 72 10 48 20 52S32 74 42 46S56 52 64 32S80 40 88 22S96 14 100 12";
const CANDLES = [58, 50, 54, 42, 47, 36, 40, 30, 36, 44, 38, 28, 32, 22, 27, 18, 24, 14, 20, 12] as const;
const DOTS = [[4, 80], [9, 62], [13, 74], [18, 52], [23, 66], [28, 44], [32, 58], [37, 36], [42, 50], [48, 60], [53, 32], [58, 46], [64, 26], [69, 40], [75, 30], [81, 18], [87, 34], [95, 12]] as const;
const NODES = [[12, 30, 16], [36, 16, 12], [30, 76, 20], [58, 48, 24], [80, 20, 14], [88, 74, 18]] as const;
const LINKS = [[0, 1], [0, 2], [1, 3], [2, 3], [3, 4], [3, 5]] as const;

const round = (body: string): SkeletonDrawing => ({ markup: svg(body, ' viewBox="0 0 240 240"') });
const ring = (paint: Record<string, string | number>) => round(draws("circle", { cx: 120, cy: 120, r: 94, ...LINE, ...paint })
  + draws("rect", { x: 82, y: 105, width: 76, height: 22, rx: 4, ...FILL }) + draws("rect", { x: 94, y: 141, width: 52, height: 10, rx: 4, ...FILL }));
const sector = (index: number) => {
  const point = (degrees: number) => {
    const angle = degrees * Math.PI / 180;
    return `${+(120 + 96 * Math.cos(angle)).toFixed(3)} ${+(120 + 96 * Math.sin(angle)).toFixed(3)}`;
  };
  // Equal neutral sectors convey a format, never measured proportions.
  return draws("path", { d: `M120 120L${point(index * 120 - 86)}A96 96 0 0 1 ${point(index * 120 + 26)}Z`, ...FILL });
};

function draw(shape: SkeletonShape, rows: SkeletonRows, columns: number): SkeletonDrawing | undefined {
  const drawn = rows === "fill" ? FILL_DRAWN : rows, reserved = rows === "fill" ? FILL_RESERVED : rows;
  const md = (tracks: number, markup: string): SkeletonDrawing => ({ tracks: `repeat(${tracks}, ${MD})`, markup });
  switch (shape) {
    case "list": return { tracks: `repeat(${reserved}, ${LG})`, markup: plot(shape, repeat(drawn, listRow)) };
    case "table": return md(reserved + 1, plot(shape, tableRow(columns, column => fine(pick(HEADS, column), "header"))
      + repeat(drawn, row => tableRow(columns, column => line(column ? pick(CELLS, row * 3 + column * 2) : pick(NAMES, row), "cell")))));
    case "heatmap": {
      // Cells share whatever height there is, so filling draws a week, not a page of rows.
      const cells = rows === "fill" ? 7 : rows;
      return md(cells, plot(shape, repeat(cells * columns, index => {
        const row = Math.floor(index / columns), column = index % columns;
        return block(pick(HEAT, row * 3 + column * 2 + Math.floor(column / 3)), "cell");
      }), ` ${COLUMNS[columns]}`));
    }
    case "kpi": return md(5, plot(shape, line("w-[min(40%,8rem)]") + block("h-[var(--reddb-spatial-control-height-md)] w-[min(60%,12rem)] rounded-md")
      + element("span", "flex gap-[var(--reddb-spatial-gap-md)]", fine("w-[min(20%,4rem)]") + fine("w-[min(36%,7rem)]"))));
    case "card": return md(10, plot(shape, block("min-h-0 w-full flex-1 rounded-lg") + block("h-[var(--reddb-spatial-control-height-3xs)] w-[min(60%,18rem)] rounded-sm")
      + line("w-[min(92%,34rem)]") + line("w-[min(70%,26rem)]")));
    case "document": return md(8, plot(shape, block("h-[var(--reddb-spatial-control-height-sm)] w-[min(56%,20rem)] rounded-md")
      + (rows === "fill" ? repeat(10, index => paragraph(pick([3, 5, 4, 2], index), index)) : paragraph(3, 0) + paragraph(4, 1)), " max-w-2xl"));
    case "detail": return md(14, plot(shape, element("span", "flex shrink-0 items-start justify-between gap-[var(--reddb-spatial-layout-gap-sm)]",
        element("span", "grid min-w-0 flex-1 gap-[var(--reddb-spatial-gap-lg)]", block("h-[var(--reddb-spatial-control-height-xs)] w-[min(60%,16rem)] rounded-md") + line("w-[min(84%,24rem)]"))
        + block("h-[var(--reddb-spatial-control-height-md)] w-24 rounded-md @max-xs:hidden"))
      + element("span", "flex h-[var(--reddb-spatial-control-height-md)] shrink-0 items-center gap-[var(--reddb-spatial-layout-gap-sm)] border-b border-muted",
        ["w-16", "w-12", "w-20", "w-14 @max-sm:hidden", "w-16 @max-sm:hidden"].map(width => line(width)).join(""))
      + element("span", "flex h-[calc(var(--reddb-spatial-control-height-md)*3)] shrink-0 gap-[var(--reddb-spatial-layout-gap-sm)]", repeat(3, card))
      + element("div", "grid shrink-0", repeat(rows === "fill" ? FILL_DRAWN : 5, fact))));
    case "bar": return md(8, plot(shape, repeat(6, index => element("span", "flex min-h-0 flex-1 items-center gap-[var(--reddb-spatial-gap-lg)]",
      fine("w-[min(18%,5rem)]") + element("span", "flex h-full min-w-0 flex-1 items-center", block(`h-3/5 rounded-e-sm ${pick(BARS, index)}`))))));
    case "column":
    case "combo": {
      // The combo's line runs above its columns, so nothing overlaps.
      const scale = shape === "combo" ? 0.62 : 1, pitch = 100 / HEIGHTS.length;
      return md(8, axes(HEIGHTS.map((height, index) => box((index + 0.2) * pitch, 100 - height * scale, pitch * 0.6, height * scale)).join("")
        + (shape === "combo" ? curve("M4 44C16 44 24 26 38 30S58 22 70 14S88 20 96 6") : ""),
      repeat(HEIGHTS.length, () => element("span", "flex min-w-0 flex-1 justify-center", fine("w-[min(56%,2.5rem)]")))));
    }
    case "line": return md(8, axes(curve(TREND)));
    case "area": return md(8, axes(curve(`${TREND}V100H0Z`, FILL)));
    case "candlestick": return md(8, axes(CANDLES.map((top, index) => {
      const x = (index + 0.5) * 100 / CANDLES.length, height = 12 + index * 5 % 11;
      const wick = (from: number, to: number) => draws("line", { x1: `${x}%`, x2: `${x}%`, y1: `${from}%`, y2: `${to}%`, ...LINE });
      return wick(top - 7, top) + box(x - 1.3, top, 2.6, height) + wick(top + height, top + height + 8);
    }).join("")));
    case "scatter": return md(8, axes(DOTS.map(([x, y]) => draws("circle", { cx: `${x}%`, cy: `${y}%`, r: 5, ...FILL })).join("")));
    case "graph": return md(8, svg(LINKS.map(([from, to]) => {
      // Each half leaves its own node a fixed gap away and they meet halfway: a
      // link that ran under a translucent node would show through it.
      const a = NODES[from]!, b = NODES[to]!, x2 = `${(a[0] + b[0]) / 2}%`, y2 = `${(a[1] + b[1]) / 2}%`;
      return [a, b].map(([x, y, r]) => draws("line", { x1: `${x}%`, y1: `${y}%`, x2, y2, ...LINE, strokeDasharray: `0 ${r + 8} 9999` })).join("");
    }).join("") + NODES.map(([x, y, r]) => draws("circle", { cx: `${x}%`, cy: `${y}%`, r, ...FILL })).join("")));
    case "pie": return round(repeat(3, sector));
    case "donut": return ring({ strokeWidth: 28, strokeDasharray: "185 12", transform: "rotate(-90 120 120)" });
    case "radial": return ring({ strokeWidth: 10 });
    default: return undefined;
  }
}

/** Shapes that repeat rows down a page. The others grow, or keep their natural height. */
const REPEATS: readonly SkeletonShape[] = ["list", "table", "document", "detail"];
const cache = new Map<string, SkeletonDrawing | undefined>();

/**
 * The passive drawing both renderers share. Every string in it is a literal of
 * this module and every count is validated, so no caller text enters the markup.
 */
export function skeletonDrawing(shape: SkeletonShape, rows?: SkeletonRows, columns?: number): SkeletonDrawing | undefined {
  const counts = skeletonCounts(rows, columns ?? (shape === "heatmap" ? 12 : 4));
  const key = `${shape}:${REPEATS.includes(shape) || shape === "heatmap" ? counts.rows : 0}:${shape === "table" || shape === "heatmap" ? counts.columns : 0}`;
  if (cache.has(key)) return cache.get(key);
  const drawing = draw(shape, counts.rows, counts.columns);
  if (cache.size >= 64) cache.delete(cache.keys().next().value!);
  cache.set(key, drawing && Object.freeze(drawing));
  return drawing;
}

/** The clip around a drawing. It is a size container, so marks answer to the skeleton's own box, not the page's. */
export function skeletonLayer(shape: SkeletonShape, rows?: SkeletonRows): string {
  return `absolute inset-0 overflow-hidden [container-type:size]${rows === "fill" && REPEATS.includes(shape) ? " [mask-image:linear-gradient(to_bottom,black_40%,transparent)]" : ""}`;
}

/**
 * Grows a filling skeleton to the end of the space it loads into.
 *
 * A parent with a definite height already bounds it through `height: 100%`. In a
 * page that only scrolls, percentages mean nothing, so this measures what is left
 * below the skeleton in the nearest region that keeps its size, and stops where
 * that region would start to scroll. It never goes below the reserved rows.
 */
export function fillSkeleton(root: HTMLElement): () => void {
  const page = root.ownerDocument.scrollingElement as HTMLElement | null;
  const height = () => root.getBoundingClientRect().height;
  const fit = () => {
    root.style.height = "";
    const natural = height(), tracks = root.style.gridTemplateRows;
    // Without its own rows only a parent that bounds the skeleton still gives it this height.
    root.style.gridTemplateRows = "none";
    const bounded = Math.abs(height() - natural) < 1;
    root.style.gridTemplateRows = tracks;
    if (bounded || !page) return;
    // An ancestor bounds the space when it clips or scrolls and does not grow with its content.
    const clips: [HTMLElement, number][] = [];
    for (let node = root.parentElement; node && node !== page; node = node.parentElement) {
      if (getComputedStyle(node).overflowY !== "visible") clips.push([node, node.clientHeight]);
    }
    root.style.height = `${natural + 2}px`;
    const port = clips.find(([node, before]) => node.clientHeight === before)?.[0] ?? page;
    root.style.height = "";
    const overflow = () => port.scrollHeight - port.clientHeight;
    const top = root.getBoundingClientRect().top - (port === page ? 0 : port.getBoundingClientRect().top + port.clientTop) + port.scrollTop;
    const space = port.clientHeight - top, before = overflow();
    if (space <= natural) return;
    root.style.height = `${space}px`;
    // Padding and content below the skeleton would now scroll: give that much back.
    root.style.height = `${Math.max(natural, space - Math.max(0, overflow() - before))}px`;
  };
  fit();
  const view = root.ownerDocument.defaultView;
  view?.addEventListener("resize", fit);
  return () => view?.removeEventListener("resize", fit);
}
