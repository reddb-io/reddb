// Calendar appearance is token-only; Bits UI owns date state, focus, and announcements.
import { tv, type VariantProps } from "tailwind-variants";
import { typeRoleMerge } from "./type-roles";

export const calendar = tv({
  slots: {
    root: [
      "w-fit min-w-0 rounded-lg border border-muted bg-background text-foreground",
      "p-[var(--reddb-spatial-inset-md)]",
    ].join(" "),
    header: "mb-[var(--reddb-spatial-gap-sm)] flex items-center justify-between gap-[var(--reddb-spatial-gap-sm)]",
    navigation: "w-[var(--reddb-spatial-control-height-sm)] shrink-0 px-0",
    heading: "min-w-0 text-center text-label",
    months: "grid gap-[var(--reddb-spatial-gap-md)]",
    grid: "w-full",
    gridHead: "text-ink-muted",
    gridRow: "grid grid-cols-7",
    headCell: "flex h-[var(--reddb-spatial-control-height-sm)] items-center justify-center text-caption font-regular",
    cell: "p-0 text-center",
    day: [
      // A day is one control square, but never wider than its column: when the
      // grid is narrower than seven squares, neighbouring days shrink side by
      // side instead of overlapping each other's targets.
      "relative mx-auto flex h-[var(--reddb-spatial-control-height-sm)] w-[var(--reddb-spatial-control-height-sm)] max-w-full items-center justify-center rounded-md",
      "text-label font-regular tabular-nums",
      // Rest, hover, pressed and focus are the quiet-control contract the
      // component wraps this slot in (wave 6A); a chosen day keeps the accent.
      "[&[data-selected]:not([data-range-middle])]:bg-primary data-[selected]:font-medium [&[data-selected]:not([data-range-middle])]:text-on-primary",
      "[&[data-selected][data-range-start]]:font-bold [&[data-selected][data-range-end]]:font-bold",
      "[&[data-selected][data-range-middle]]:font-regular data-[range-middle]:rounded-none data-[range-middle]:bg-state-selected",
      "[&[data-range-start]:not([data-range-end])]:rounded-e-none [&[data-range-end]:not([data-range-start])]:rounded-s-none",
      "[&[data-highlighted]:not([data-selected])]:bg-state-subtle [&[data-highlighted]:not([data-selected])]:rounded-none",
      "[&[data-highlighted][data-preview-end]:not([data-selected])]:rounded-md [&[data-highlighted][data-preview-end]:not([data-selected])]:ring-1 [&[data-highlighted][data-preview-end]:not([data-selected])]:ring-inset [&[data-highlighted][data-preview-end]:not([data-selected])]:ring-control-edge",
      "data-[disabled]:pointer-events-none data-[disabled]:opacity-35",
      "data-[unavailable]:line-through data-[unavailable]:opacity-60",
      "data-[outside-month]:text-ink-muted data-[outside-month]:opacity-50",
      "data-[today]:after:absolute data-[today]:after:bottom-1 data-[today]:after:size-1 data-[today]:after:rounded-full data-[today]:after:bg-current",
    ].join(" "),
  },
}, typeRoleMerge);

export type CalendarVariants = VariantProps<typeof calendar>;
