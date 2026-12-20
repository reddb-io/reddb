// Keyboard selection for an EventLog whose events open a detail pane, shared by
// the Svelte and React adapters. Selection follows the arrows, as a list of
// log lines in a developer console: the event the person lands on is opened.

/** The event id a key moves the selection to, or `undefined` when the key does not select. */
export function eventLogSelectionKey(
  key: string,
  ids: readonly string[],
  selected: string | null | undefined,
): string | undefined {
  if (!ids.length) return undefined;
  const at = selected == null ? -1 : ids.indexOf(selected);
  const last = ids.length - 1;
  switch (key) {
    case "ArrowDown":
      return ids[at < 0 ? 0 : Math.min(at + 1, last)];
    case "ArrowUp":
      return ids[at < 0 ? last : Math.max(at - 1, 0)];
    case "Home":
      return ids[0];
    case "End":
      return ids[last];
    case "Enter":
    case " ":
      return ids[at < 0 ? 0 : at];
    default:
      return undefined;
  }
}

/**
 * Scrolls the EventLog's virtual list so the event at `index` is in view, then
 * focuses its row once the list has drawn it: a row outside the window is not
 * in the DOM until the list scrolls.
 */
export function revealEventRow(list: HTMLElement, index: number, id: string): void {
  const pitch = list.querySelector<HTMLElement>("[data-virtual-key]")?.offsetHeight ?? 0;
  if (pitch) {
    const top = index * pitch;
    if (top < list.scrollTop) list.scrollTop = top;
    else if (top + pitch > list.scrollTop + list.clientHeight) list.scrollTop = top + pitch - list.clientHeight;
  }
  const focus = (tries: number) => {
    const row = list.querySelector<HTMLElement>(`[data-event-id="${CSS.escape(id)}"]`);
    if (row) row.focus({ preventScroll: true });
    else if (tries > 0) requestAnimationFrame(() => focus(tries - 1));
  };
  requestAnimationFrame(() => focus(3));
}
