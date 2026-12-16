/** Truncate at a whole reading. Keep the full accessible text and every measured width. */
export function fitLegend(node: HTMLElement, mode?: "scroll" | "truncate") {
  const items = () => Array.from(node.children).filter((el): el is HTMLElement =>
    el instanceof HTMLElement && !el.hasAttribute("data-more"));
  let truncate = mode === "truncate";
  function fit() {
    const clipped = truncate && node.scrollWidth > node.clientWidth;
    const marker = node.querySelector<HTMLElement>("[data-more]");
    marker?.toggleAttribute("data-clipped", clipped);
    const parent = node.getBoundingClientRect();
    const rtl = getComputedStyle(node).direction === "rtl";
    const reserved = clipped ? (marker?.offsetWidth ?? 0) + parseFloat(getComputedStyle(node).columnGap || "0") : 0;
    for (const item of items()) {
      const rect = item.getBoundingClientRect();
      const end = rtl ? parent.right - rect.left : rect.right - parent.left;
      item.style.visibility = clipped && end > parent.width - reserved ? "hidden" : "";
    }
  }
  const resize = typeof ResizeObserver === "undefined" ? undefined : new ResizeObserver(fit);
  function observe() {
    resize?.disconnect();
    resize?.observe(node);
    for (const item of items()) resize?.observe(item);
    fit();
  }
  function navigate(event: KeyboardEvent) {
    if (truncate || event.altKey || event.ctrlKey || event.metaKey || event.shiftKey || node.scrollWidth <= node.clientWidth) return;
    const rtl = getComputedStyle(node).direction === "rtl";
    if (event.key === "Home") node.scrollLeft = 0;
    else if (event.key === "End") node.scrollLeft = node.scrollWidth * (rtl ? -1 : 1);
    else return;
    event.preventDefault();
    event.stopPropagation();
  }
  node.addEventListener("keydown", navigate);
  const changes = new MutationObserver(observe);
  changes.observe(node, { childList: true });
  observe();
  return {
    update(next?: "scroll" | "truncate") {
      truncate = next === "truncate";
      node.scrollLeft = 0;
      fit();
    },
    destroy() {
      node.removeEventListener("keydown", navigate);
      changes.disconnect();
      resize?.disconnect();
    },
  };
}
