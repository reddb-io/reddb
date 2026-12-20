import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";
import type { VirtualListUnit } from "./core/contracts/virtuallist";
import { EVENT_LOG_SPEC_SIZE_OPTIONS, EVENT_LOG_SPEC_TIME_POSITION_OPTIONS, eventLogSpec } from "./event-log.spec-recipe";

// The header, the title, each event's two stacked lines (muted time and source
// over the message) and the one-line layout (dot, source tag, message, then
// the duration and time figures) are the Spec's (event-log.spec.json), with
// the row role each event takes. The web adds wrapping, truncation and the
// retention note.
export const eventLog = tv({
  extend: eventLogSpec,
  slots: {
    root: "wrap-break-word",
    header: "mb-[var(--reddb-spatial-gap-md)]",
    title: "m-0 wrap-break-word",
    text: "m-0 wrap-break-word text-caption text-ink-muted",
    meta: "[&>time]:shrink-0 [&>span]:min-w-0 [&>span]:truncate",
    message: "m-0 truncate",
    tag: "max-w-[40%] truncate",
    summary: "m-0 truncate",
    figure: "whitespace-nowrap",
    // The Spec's event parts, named so the selection variants may address them.
    row: "",
    line: "",
    scroll: "",
  },
  variants: {
    // Unframed, a host pane names the log: the title stays for assistive technology.
    framed: { true: {}, false: { title: "sr-only" } },
    // With no follow control, the bare header row takes no space either.
    bare: { true: { header: "sr-only" }, false: {} },
    // An event that opens a detail pane: the hover and focus a ListRow shows.
    selectable: {
      true: {
        row: "cursor-pointer hover:bg-state-hover focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-focus",
        line: "cursor-pointer hover:bg-state-hover focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-focus",
      },
      false: {},
    },
    // The selected event, in the shared selection fill a selected ListRow takes.
    selected: {
      true: { row: "bg-state-selected hover:bg-state-selected", line: "bg-state-selected hover:bg-state-selected" },
      false: {},
    },
  },
  defaultVariants: { selectable: false, selected: false, bare: false },
}, typeRoleMerge);

export type EventLogVariants = VariantProps<typeof eventLog>;

/** Every EventLog size, smallest first. */
export const EVENT_LOG_SIZES = EVENT_LOG_SPEC_SIZE_OPTIONS;
export type EventLogSize = (typeof EVENT_LOG_SIZES)[number];

/** Every EventLog layout: `stacked` puts each event on two lines, `line` on one dense row. */
export const EVENT_LOG_LAYOUTS = ["stacked", "line"] as const;
export type EventLogLayout = (typeof EVENT_LOG_LAYOUTS)[number];

/** Where the line layout puts the time: `leading` after the status dot, or `trailing` (default) last. */
export const EVENT_LOG_TIME_POSITIONS = EVENT_LOG_SPEC_TIME_POSITION_OPTIONS;
export type EventLogTimePosition = (typeof EVENT_LOG_TIME_POSITIONS)[number];

/** How many row-role units one event takes in each layout. */
export const EVENT_LOG_LAYOUT_UNITS = { stacked: 2, line: 1 } as const satisfies Record<EventLogLayout, number>;

/** The Density role each event is units of: the Spec's `row` min height at that size. */
export const EVENT_LOG_ROW_UNITS = {
  xs: "row-2xs",
  sm: "row-xs",
  md: "control-height-md",
  lg: "control-height-lg",
} as const satisfies Record<EventLogSize, VirtualListUnit>;
