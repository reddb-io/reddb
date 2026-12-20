/** Point toward the next action. Only right-to-left layouts mirror the glyph. */
export function sidebarToggleIcon(expanded: boolean) {
  return expanded ? "arrow-left-from-line" : "arrow-right-from-line";
}

/**
 * The ground a SidebarPanel sits on. In an Application region it is a working
 * pane, on the page like the editor beside it, and only the rail is chrome; in
 * any other region it stays on the sunken step. An explicit surface wins.
 */
export function sidebarPanelSurface(surface: "base" | "sunken" | undefined, theme: string | undefined): "base" | "sunken" {
  return surface ?? (theme === "application" ? "base" : "sunken");
}

// Menu width is independent of the data pane. Keep the last expanded width
// across collapse and let the host choose when to switch to a mobile Drawer.
export const panelWidth = { min: 208, initial: 272, max: 400, step: 8 } as const;

export function resizePanel(commit: (width: number) => void) {
  let drag: { id: number; start: number; width: number; direction: number } | undefined;
  const constrain = (width: number) =>
    commit(Math.max(panelWidth.min, Math.min(panelWidth.max, Math.round(width))));
  const direction = (element: HTMLElement) => element.matches(":dir(rtl)") ? -1 : 1;
  return {
    start(element: HTMLElement, id: number, x: number, width: number) {
      if (drag) return;
      element.setPointerCapture(id);
      drag = { id, start: x, width, direction: direction(element) };
    },
    move(id: number, x: number) {
      if (drag?.id === id) constrain(drag.width + (x - drag.start) * drag.direction);
    },
    end(id: number) {
      if (drag?.id === id) drag = undefined;
    },
    key(element: HTMLElement, key: string, width: number) {
      if (key === "Enter" || key === " ") commit(panelWidth.initial);
      else if (key === "Home") commit(panelWidth.min);
      else if (key === "End") commit(panelWidth.max);
      else if (key === "ArrowLeft" || key === "ArrowRight") {
        const step = key === "ArrowRight" ? panelWidth.step : -panelWidth.step;
        constrain(width + direction(element) * step);
      } else return false;
      return true;
    },
  };
}
