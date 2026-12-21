import type { InspectorPanelSize } from "../../composites/settings.variants";

/** A labelled scrolling inspector with persistent identity, navigation and view controls. */
export interface InspectorPanelContract {
  /** Size relative to Density: `md` (default) is a desktop inspector, `sm` and `xs` a tool window's denser panel, `lg` a touch-first one. The details start on the header's inset. */
  size?: InspectorPanelSize;
  /** Accessible name of the detail section. */
  label: string;
  /** Accessible name of the scrolling viewport. */
  scrollLabel: string;
}
