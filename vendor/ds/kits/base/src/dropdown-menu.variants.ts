import { dropdownMenuSpec } from "./dropdown-menu.spec-recipe";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const dropdownMenu = tv({
  // The Spec owns the surface inset and each row's line, radius, type role
  // and every size's height floor and inline inset; the web keeps the exact
  // row height, the glyph pairing and the interaction states.
  extend: dropdownMenuSpec,
  slots: {
    content: "min-w-48 overflow-hidden",
    group: "flex flex-col",
    heading: "px-[var(--reddb-spatial-inset-sm)] py-1 text-caption font-medium text-ink-muted",
    separator: "my-1 h-px bg-muted",
    item: [
      "select-none text-start outline-hidden",
      "leading-tight [--reddb-glyph-size:var(--reddb-type-label-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-label-glyph-gap)]",
      "transition-[transform,scale] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] active:scale-[var(--reddb-motion-press-scale)] reddb-press-reach",
      "data-[highlighted]:bg-state-selected data-[disabled]:pointer-events-none data-[disabled]:opacity-50",
    ].join(" "),
    // A row's glyph follows its label: the row's type role sets the
    // glyph size and gap, the same at every menu size and Density.
    icon: "me-[var(--reddb-glyph-gap)] inline-flex size-[var(--reddb-glyph-size)] shrink-0",
    label: "min-w-0 truncate",
    shortcut: "ms-auto shrink-0 ps-[var(--reddb-spatial-inset-md)]",
    // A checked row's mark sits at the row's end, as a Select's chosen option does.
    check: "ms-auto inline-flex size-[var(--reddb-glyph-size)] shrink-0 ps-[var(--reddb-glyph-gap)] box-content",
  },
  variants: {
    size: {
      xs: {
        item: "h-[var(--reddb-spatial-control-height-xs)] [--reddb-glyph-size:var(--reddb-type-caption-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-caption-glyph-gap)]",
      },
      sm: {
        item: "h-[var(--reddb-spatial-control-height-sm)]",
      },
      md: {
        item: "h-[var(--reddb-spatial-control-height-md)]",
      },
      lg: {
        item: "h-[var(--reddb-spatial-control-height-lg)]",
      },
    },
  },
  defaultVariants: { size: "md" },
}, typeRoleMerge);

export type DropdownMenuVariants = VariantProps<typeof dropdownMenu>;
export type DropdownMenuSize = NonNullable<DropdownMenuVariants["size"]>;
export const DROPDOWN_MENU_SIZES = ["xs", "sm", "md", "lg"] as const satisfies readonly DropdownMenuSize[];
