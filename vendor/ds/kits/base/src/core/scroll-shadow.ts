/**
 * The scroll shadow under a sticky header: none at rest, `--reddb-shadow-sm`
 * once one row has passed under the header. Its opacity follows the scroll
 * position, so it stays under calm and reduced motion.
 *
 * The Tokens Layer draws it on `.reddb-scroll-shadow`, on a scroll timeline
 * where the engine has one, over `--reddb-scroll-shadow-range` (a registered
 * `<length>`, the component's row height) from `--reddb-scroll-shadow-start`.
 * This sets that start on the scroller: where the header comes to rest against
 * its top, below a caption that scrolls away first, so the ramp begins as rows
 * begin to pass under the header. Without scroll timelines (Firefox) the same
 * keyframe runs paused at `--reddb-scroll-progress`, which this also sets from
 * the scroll position.
 *
 * A table whose rows take no Density role sets no range; this measures its
 * first row instead and sets that on the scroller.
 */
export function scrollShadow(scroller: HTMLElement): () => void {
  const view = scroller.ownerDocument.defaultView;
  if (!view) return () => {};
  const timeline = view.CSS?.supports?.("animation-timeline: scroll()") ?? false;
  let start = 0;
  let range = Number.NaN;
  let measuredRow = false;

  const measure = () => {
    const header = scroller.querySelector<HTMLElement>(".reddb-scroll-shadow");
    // The range is the header's (it inherits the scroller's when it sets none).
    if (measuredRow) scroller.style.removeProperty("--reddb-scroll-shadow-range");
    range = Number.parseFloat(view.getComputedStyle(header ?? scroller).getPropertyValue("--reddb-scroll-shadow-range"));
    const row = range > 0 || !header ? undefined : firstRow(header);
    measuredRow = Boolean(row);
    if (row) {
      range = row.getBoundingClientRect().height;
      scroller.style.setProperty("--reddb-scroll-shadow-range", `${range}px`);
    }
    start = header ? restingTop(scroller, header) : 0;
    if (start > 0) scroller.style.setProperty("--reddb-scroll-shadow-start", `${start}px`);
    else scroller.style.removeProperty("--reddb-scroll-shadow-start");
  };
  const update = () => {
    if (timeline) return;
    const progress = scrollProgress(scroller.scrollTop - start, range);
    if (progress > 0) scroller.style.setProperty("--reddb-scroll-progress", String(progress));
    else scroller.style.removeProperty("--reddb-scroll-progress");
  };

  measure();
  update();
  // A caption that wraps, or a Density that changes the row, moves the start.
  const resize = view.ResizeObserver ? new view.ResizeObserver(() => (measure(), update())) : undefined;
  resize?.observe(scroller);
  if (scroller.firstElementChild) resize?.observe(scroller.firstElementChild);
  if (!timeline) scroller.addEventListener("scroll", update, { passive: true });
  return () => {
    resize?.disconnect();
    scroller.removeEventListener("scroll", update);
    scroller.style.removeProperty("--reddb-scroll-shadow-start");
    scroller.style.removeProperty("--reddb-scroll-progress");
    if (measuredRow) scroller.style.removeProperty("--reddb-scroll-shadow-range");
  };
}

/** The first row a table header's rows pass under, to measure as the range. */
function firstRow(header: HTMLElement): HTMLElement | undefined {
  return header.tagName === "THEAD" ? header.closest("table")?.tBodies[0]?.rows[0] : undefined;
}

/**
 * Where the header rests in the scroller's content: the rows' top, less the
 * header's own height. Measured from the rows, which do not stick, so it holds
 * while the header is stuck.
 */
function restingTop(scroller: HTMLElement, header: HTMLElement): number {
  const rows = header.tagName === "THEAD" ? header.closest("table")?.tBodies[0] : header.nextElementSibling;
  if (!rows) return 0;
  const top = rows.getBoundingClientRect().top - scroller.getBoundingClientRect().top - scroller.clientTop + scroller.scrollTop;
  return Math.max(0, top - header.getBoundingClientRect().height);
}

/** How far the shadow has come in, 0 to 1, `top` px into a ramp of `range` px. */
export function scrollProgress(top: number, range: number): number {
  if (top <= 0) return 0;
  if (!(range > 0)) return 1;
  return Math.min(top / range, 1);
}
