import { getContext, setContext } from "svelte";

export interface VisualizationHoverContext {
  readonly hoveredId: () => string | null;
  enter(id: string, label: string, event: PointerEvent): void;
  move(event: PointerEvent): void;
  leave(id: string): void;
}

const KEY = Symbol("reddb:visualization-hover");

export function setVisualizationHover(ctx: VisualizationHoverContext): void {
  setContext(KEY, ctx);
}

export function getVisualizationHover(): VisualizationHoverContext | undefined {
  return getContext<VisualizationHoverContext | undefined>(KEY);
}
