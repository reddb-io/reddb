// The explorers' view switches, shared by both native adapters. Each switch is
// a Base ToggleGroup (ADR 0054: peers share a size), so its options keep the
// words the hand-rolled buttons showed.
import type { ToggleGroupOption } from "@reddb-io/design-system/base";

export type GraphExplorerView = "canvas" | "svg" | "table";

/** GraphExplorer's representations, in toolbar order. */
export const graphExplorerViews: readonly ToggleGroupOption[] = [
  { value: "canvas", label: "canvas" },
  { value: "svg", label: "svg" },
  { value: "table", label: "table" },
];

/** QueueExplorer's modes, in toolbar order. */
export const queueExplorerModes: readonly ToggleGroupOption[] = [
  { value: "events", label: "events" },
  { value: "messages", label: "messages" },
  { value: "commands", label: "commands" },
  { value: "json", label: "json" },
];
