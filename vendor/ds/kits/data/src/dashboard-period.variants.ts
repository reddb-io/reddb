import { BUTTON_STILL, typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import { tv } from "@reddb-io/design-system/base/recipes";
import { DASHBOARD_PERIOD_FILTER_SPEC_SIZE_OPTIONS, dashboardPeriodFilterSpec } from "./dashboard-period-filter.spec-recipe";

/** The period filter's four sizes, from its Spec: the trigger's control step. */
export const DASHBOARD_PERIOD_FILTER_SIZES = DASHBOARD_PERIOD_FILTER_SPEC_SIZE_OPTIONS;
export type DashboardPeriodFilterSize = (typeof DASHBOARD_PERIOD_FILTER_SIZES)[number];

/** The trigger's frame, from the Spec (dashboard-period-filter.spec.json): a Select's row, edge and radius. */
export const dashboardPeriodFilter = tv({ extend: dashboardPeriodFilterSpec }, typeRoleMerge);

// Use the same grid height for four-, five- and six-week pages. Only weeks
// containing dates consume that space, so the shortcuts follow the last dates.
const weeks = "[&_tbody]:grid [&_tbody]:auto-rows-[var(--week-height)] [--week-height:var(--reddb-spatial-control-height-md)] [&_[data-visible-weeks='5']]:[--week-height:calc(var(--reddb-spatial-control-height-md)*6/5)] [&_[data-visible-weeks='4']]:[--week-height:calc(var(--reddb-spatial-control-height-md)*6/4)]";


/** Keep the active calendars at the same width while the disclosure opens. */
export const dashboardPeriodPicker = tv({
  slots: {
    panel: "p-[var(--reddb-spatial-inset-sm)] rounded-md border border-elevation-overlay-border bg-elevation-overlay-surface text-elevation-overlay-foreground shadow-elevation-overlay w-fit max-w-[min(calc(100dvw-var(--reddb-spatial-gap-md)),var(--bits-floating-available-width,var(--available-width,100dvw)))] max-h-[min(100dvh,var(--bits-floating-available-height,var(--available-height,100dvh)))] overflow-y-auto",
    layout: "flex min-w-0 flex-col gap-[var(--reddb-spatial-gap-md)]",
    main: "flex w-80 max-w-full min-w-0 flex-col gap-[var(--reddb-spatial-gap-md)]",
    calendar: `${weeks} relative w-full border-0 bg-transparent p-0`,
    months: `${weeks} [&_[data-calendar-month-title]]:font-regular relative w-full border-0 bg-transparent p-0 [&_[data-calendar-months]]:grid-cols-2 [&_[data-calendar-month-title]]:table-caption [&_[data-calendar-heading]]:sr-only [&_[data-calendar-nav]]:absolute [&_[data-calendar-nav]]:inset-x-0 [&_[data-calendar-nav]]:top-0 [&_[data-calendar-nav]]:pointer-events-none [&_[data-calendar-nav]_button]:pointer-events-auto`,
    day: "h-full w-full transition-[transform,scale] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] active:scale-[var(--reddb-motion-press-scale)] reddb-press-reach data-[outside-month]:invisible [&[data-selected][data-range-middle]]:bg-primary/25",
    segment: `px-[var(--reddb-spatial-gap-sm)] text-caption rounded-none border-0 border-b-2 border-transparent bg-transparent font-regular transition-[transform,scale] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] active:scale-[var(--reddb-motion-press-scale)] reddb-press-reach ${BUTTON_STILL} aria-pressed:border-foreground aria-pressed:bg-state-selected aria-pressed:text-foreground`,
    shortcuts: "border-t border-muted pt-[var(--reddb-spatial-gap-sm)]",
    quick: `px-[var(--reddb-spatial-gap-sm)] text-caption font-regular transition-[transform,scale] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] active:scale-[var(--reddb-motion-press-scale)] reddb-press-reach ${BUTTON_STILL} aria-pressed:bg-state-selected aria-pressed:text-foreground`,
    // The rail's +/− toggle sits among the chips, still like them.
    more: BUTTON_STILL,
    tools: "flex flex-wrap items-center justify-between gap-[var(--reddb-spatial-gap-sm)]",
    endpoints: "border-b border-muted pb-[var(--reddb-spatial-inset-sm)] grid grid-cols-1 gap-[var(--reddb-spatial-gap-sm)]",
    bound: "font-regular [&_label]:sr-only [&_[data-time-field]]:items-center [&_[data-time-field]]:gap-0 [&_[data-time-field]]:rounded-md [&_[data-time-field]]:border [&_[data-time-field]]:border-control-edge [&_[data-time-field]]:bg-background [&_[data-time-field]]:px-[var(--reddb-spatial-gap-sm)] [&_input]:h-[var(--reddb-spatial-control-height-sm)] [&_input]:w-[3ch] [&_input]:min-w-0 [&_input]:border-0 [&_input]:bg-transparent [&_input]:text-caption [&_button]:px-[var(--reddb-spatial-gap-sm)] [&_button]:text-caption flex flex-wrap items-end gap-[var(--reddb-spatial-gap-sm)] numeric",
    extras: "flex min-w-0 flex-col border-t border-muted pt-[var(--reddb-spatial-inset-sm)]",
    choice: `px-[var(--reddb-spatial-gap-sm)] text-caption font-regular w-full justify-start whitespace-normal text-start transition-[transform,scale] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] active:scale-[var(--reddb-motion-press-scale)] reddb-press-reach ${BUTTON_STILL} aria-pressed:bg-state-selected`,
  },
  // The fields and shortcut rail follow the calendar's own one/two month choice.
  variants: {
    paired: {
      true: {
        layout: "flex-row",
        endpoints: "grid-cols-2",
        main: "w-[calc(16*var(--reddb-spatial-control-height-md)+4*var(--reddb-spatial-gap-md))]",
        extras: "w-[calc(5*var(--reddb-spatial-control-height-md)+4*var(--reddb-spatial-gap-md))] shrink-0 border-s border-t-0 ps-[var(--reddb-spatial-inset-md)] pt-0",
      },
    },
  },
}, typeRoleMerge);
