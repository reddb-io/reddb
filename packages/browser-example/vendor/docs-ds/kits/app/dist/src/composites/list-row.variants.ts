// ListRow's styling. See button.variants.ts for the split, the colour rule and
// the spatial rule.
//
// Slots, because a row is a rail: a leading affordance, a two-line text block
// that must truncate rather than wrap, and a trailing rail pushed to the end.
// Those four have to agree about height and gap, so one `size` moves them
// together.
//
// `interactive` is not a caller's choice — the component sets it from whether
// the row actually does anything (see ListRow.svelte). A row that looks
// pressable and is not is the lie this axis exists to prevent, so it cannot be
// set independently of the element that carries the behavior.

import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import { listRowSpec } from "./list-row.spec-recipe";

// The row's `size` picks WHICH spatial role each slot wears, and the
// document's Density stop decides what those roles resolve to. A small row
// inside a spacious page is therefore a small row, laid out spaciously — which
// is the arrangement a dense table inside a marketing page actually wants.
// The Spec (packages/catalogue/specs/app/list-row.spec.json) owns the four
// sizes, so GPUI draws the same geometry:
//   - `xs`: the row-xs role (22px at Tiny), for a dense index;
//   - `sm`: the default, the row-sm role (24px at Tiny);
//   - `md`: the row-md role, exactly a one-line table row at every Density;
//   - `lg`: control-xl, a roomy row for a short list that leads a page, taller
//     than a table row at every Density.
// It also owns `variant`, the row's chrome: `list` draws the divider between
// stacked rows; `nav`, for a sidebar tree or navigation, drops the divider and
// rounds the row, so the selected fill reads as a pill rather than a band.

const INTERACTIVE = {
  true: {
    // Hover, pressed, focus and disabled are the quiet-control contract the
    // component wraps an interactive row in (wave 6A).
    root: "cursor-pointer transition-none",
  },
  false: { root: "" },
} as const;

const SELECTED = {
  /** The row this list is currently about. */
  true: { root: "bg-state-selected", title: "font-medium text-foreground" },
  false: { root: "" },
} as const;

export const listRow = tv({
  extend: listRowSpec,
  slots: {
    // `text-start` rather than the browser's default, because this same row is
    // sometimes a <button>, which centres its text.
    root: "text-start",
    leading: "shrink-0",
    // The indent a nested row draws before everything else, one inset per level.
    indent: "shrink-0 self-stretch",
    text: "gap-0.5",
    title: "truncate",
    description: "truncate",
    trailing: "ms-auto shrink-0",
    // With an action rail, the row's link or button is this part: its
    // ::before stretches over the whole row, so the row stays one target,
    // while the action sits above it and never activates the row.
    // The row's root draws the hover and pressed fills, so this part keeps only the focus ring.
    main: "flex min-w-0 flex-1 items-center gap-[inherit] text-start hover:bg-transparent active:bg-transparent active:scale-100 before:absolute before:inset-0 before:content-['']",
    action: "relative ms-auto shrink-0",
    // A group's count reads as a figure beside the title.
    count: "shrink-0 numeric",
    // The disclosure chevron points down while expanded and turns to the inline end when not.
    indicator:
      "shrink-0 transition-[rotate] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] data-[expanded=false]:-rotate-90 rtl:data-[expanded=false]:rotate-90",
  },
  variants: {
    interactive: INTERACTIVE,
    selected: SELECTED,
    /** A row that holds an action rail: the root positions the stretched target. */
    split: {
      true: { root: "relative" },
      false: { root: "" },
    },
    /**
     * A transient lock: the row and its action rail stop taking the pointer and
     * the row stays at full strength, over the quiet control's `aria-disabled` fade.
     */
    inert: {
      true: { root: "pointer-events-none aria-disabled:opacity-100", main: "aria-disabled:opacity-100" },
      false: { root: "" },
    },
  },
  compoundVariants: [
    // The eyebrow's case; its size, tracking, weight and muted ink are the Spec's.
    // A header's actions stay faint until the row is hovered or holds focus.
    {
      variant: "group",
      class: {
        root: "group/list-row",
        title: "uppercase",
        action:
          "opacity-45 transition-opacity duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] group-hover/list-row:opacity-100 group-focus-within/list-row:opacity-100",
      },
    },
  ],
  defaultVariants: { size: "sm", variant: "list", interactive: false, selected: false, split: false, inert: false },
}, typeRoleMerge);

export type ListRowVariants = VariantProps<typeof listRow>;
export type ListRowSize = NonNullable<ListRowVariants["size"]>;

export type ListRowVariant = NonNullable<ListRowVariants["variant"]>;

export const LIST_ROW_SIZES = ["xs", "sm", "md", "lg"] as const satisfies readonly ListRowSize[];
export const LIST_ROW_VARIANTS = ["list", "nav", "group"] as const satisfies readonly ListRowVariant[];

/** The Density icon sizes a leading rail can take, by name. */
export const LIST_ROW_LEADING_WIDTHS = ["icon-sm", "icon-md", "icon-lg", "icon-xl"] as const;
/** A leading rail's width: a Density icon size, or a width in `ch`. */
export type ListRowLeadingWidth = (typeof LIST_ROW_LEADING_WIDTHS)[number] | `${number}ch`;

/** The CSS width a leading rail takes. */
export function listRowLeadingWidth(width: ListRowLeadingWidth): string {
  return width.endsWith("ch") ? width : `var(--reddb-spatial-${width.replace("icon-", "icon-size-")})`;
}

/**
 * The size a row takes when the caller names none: `sm` for every variant, a
 * group header included, so the gap-lg above a later group alone sets the rhythm.
 * `variant` is accepted for compatibility and no longer changes the answer.
 */
export function listRowSize(size: ListRowSize | undefined, _variant?: ListRowVariant): ListRowSize {
  return size ?? "sm";
}
