// ToggleGroup's public option contract and token-only group appearance seam.
import { BUTTON_STILL } from "./button.variants";
import { toggleGroupSpec } from "./toggle-group.spec-recipe";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export interface ToggleGroupOption {
  value: string;
  label: string;
  disabled?: boolean;
}

export const toggleGroup = tv({
  // The Spec owns the contour (one Button tall, its edge and radius), each
  // size's segment inset and type role, and the emphasis; the web keeps the
  // dividers, the pressed edge, the scrolling and the touch target.
  extend: toggleGroupSpec,
  slots: {
    root: "min-w-0",
    // The standard segmented control (maintainer decision, 2026-10-06): the
    // group is exactly one Button tall — the control height of its `size`,
    // its border included — and its segments sit flush, split by control-edge
    // dividers. This deliberately drops the inset the group carried since
    // issue 423.
    list: "box-border w-fit max-w-full flex-nowrap",
    // Every option carries the 2px bottom edge the pressed indicator paints,
    // transparent until pressed, so choosing an option moves nothing. Each
    // option but the last draws the divider on its inline end; the outer
    // segments follow the group's rounding so a pressed fill stays inside it.
    option: [
      "h-auto rounded-none border-0 border-b-2 border-e border-transparent border-e-control-edge last:border-e-0",
      "first:rounded-s-md last:rounded-e-md",
      // The list sets the height; a segment stretches to it instead of
      // adding a Button's own minimum inside the list's border.
      "min-h-0 shrink-0 whitespace-nowrap",
      // A segment squashes when pressed but never lifts out of its row (BUTTON_STILL).
      BUTTON_STILL,
      // Drawn inside the segment: the scrolling list would clip an outer ring.
      "focus-visible:-outline-offset-2",
      // The list's 1px border sits outside the stretched segment; the hit area
      // reaches over it so a segment keeps the full touch target.
      "relative before:absolute before:inset-x-0 before:top-1/2 before:h-[max(100%,var(--reddb-spatial-target-min))] before:-translate-y-1/2 before:content-['']",
    ].join(" "),
  },
  variants: {
    // Peers share a size: the group takes the same eight steps, 3xs–2xl,
    // as Button and the fields, so a ToggleGroup sits level
    // with an Input or Select of the same size. The contour is one step's
    // control height at 100% text (`min-h`, so enlarged text grows it); the
    // segments stretch to it with the step's inset and Button's text size.
    // The line height comes last: a text size would otherwise merge it away.
    size: {
      "3xs": { option: "font-medium leading-tight" },
      "2xs": { option: "font-medium leading-tight" },
      xs: { option: "font-medium leading-tight" },
      sm: { option: "font-medium leading-tight" },
      md: { option: "leading-tight" },
      lg: { option: "leading-tight" },
      xl: { option: "leading-tight" },
      "2xl": { option: "leading-tight" },
    },
    // `outline`, the default, is the edged contour split by control-edge
    // dividers, the pressed option marked by a 2px ink edge. `filled` is the
    // quiet one for a dense tool: a muted track with no outer edge, no
    // dividers and no pressed edge; the pressed option's selected fill alone
    // marks it.
    variant: {
      outline: {},
      filled: { option: "border-e-0 aria-pressed:border-b-transparent" },
    },
    // An error edges the whole group in the danger role, as an invalid Input
    // is edged; the separators between options keep the control edge.
    invalid: { true: { list: "border-feedback-danger-border" } },
    // What a group wider than its container does. `scroll`, the
    // default, keeps one line that scrolls inside its own contour, and a
    // focused segment scrolls itself into view; `wrap` adds lines and keeps
    // every segment whole. `min-h` keeps either one Button tall at 100% text.
    // A wrapped group cannot keep one contour around ragged lines, so its
    // segments become separate chips: each draws its own edge and rounding,
    // a gap apart, and each line keeps the size's control height.
    overflow: {
      scroll: { list: "flex-nowrap overflow-x-auto overscroll-x-contain [scrollbar-width:thin]" },
      wrap: {
        list: "h-auto min-h-0 flex-wrap gap-[var(--reddb-spatial-gap-sm)] overflow-visible rounded-none border-0",
        option: "rounded-md first:rounded-md last:rounded-md border border-b-2 border-control-edge last:border-e",
      },
    },
  },
  compoundVariants: [
    { overflow: "wrap", size: "3xs", class: { option: "min-h-[var(--reddb-spatial-control-height-3xs)]" } },
    { overflow: "wrap", size: "2xs", class: { option: "min-h-[var(--reddb-spatial-control-height-2xs)]" } },
    { overflow: "wrap", size: "xs", class: { option: "min-h-[var(--reddb-spatial-control-height-xs)]" } },
    { overflow: "wrap", size: "sm", class: { option: "min-h-[var(--reddb-spatial-control-height-sm)]" } },
    { overflow: "wrap", size: "md", class: { option: "min-h-[var(--reddb-spatial-control-height-md)]" } },
    { overflow: "wrap", size: "lg", class: { option: "min-h-[var(--reddb-spatial-control-height-lg)]" } },
    { overflow: "wrap", size: "xl", class: { option: "min-h-[var(--reddb-spatial-control-height-xl)]" } },
    { overflow: "wrap", size: "2xl", class: { option: "min-h-[var(--reddb-spatial-control-height-2xl)]" } },
    // Wrapped filled chips each take the muted fill instead of an edge.
    { overflow: "wrap", variant: "filled", class: { option: "border-0 bg-muted" } },
  ],
  defaultVariants: { size: "md", overflow: "scroll", variant: "outline" },
}, typeRoleMerge);

export const TOGGLE_GROUP_OVERFLOWS = ["scroll", "wrap"] as const;
export type ToggleGroupOverflow = (typeof TOGGLE_GROUP_OVERFLOWS)[number];

export type ToggleGroupVariants = VariantProps<typeof toggleGroup>;
/** A ToggleGroup's height step: Button's and the fields' `sm | md | lg`. */
export type ToggleGroupSize = NonNullable<ToggleGroupVariants["size"]>;
export const TOGGLE_GROUP_SIZES = ["3xs", "2xs", "xs", "sm", "md", "lg", "xl", "2xl"] as const satisfies readonly ToggleGroupSize[];
/** A ToggleGroup's emphasis: `outline` (default) or the quiet `filled`. */
export type ToggleGroupVariant = NonNullable<ToggleGroupVariants["variant"]>;
export const TOGGLE_GROUP_VARIANTS = ["outline", "filled"] as const satisfies readonly ToggleGroupVariant[];
