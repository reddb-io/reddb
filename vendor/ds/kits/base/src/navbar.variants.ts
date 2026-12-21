import { BUTTON_STILL } from "./button.variants";
import { tv, type VariantProps } from "./tv";
import type { NavbarAlign, NavbarCollapse } from "./core/navbar";
import { typeRoleMerge } from "./type-roles";

const ALIGN = {
  start: {
    brand: "shrink-0 empty:hidden",
    links: "grow justify-start",
    actions: "ms-auto shrink-0 justify-end empty:hidden",
  },
  // Brand and actions share the free space evenly so the links sit centred,
  // but never narrower than their own content: a Logo can shrink, and a rail
  // too narrow for its links would otherwise slide them over it.
  center: {
    brand: "min-w-max grow basis-0 justify-start",
    links: "min-w-0 justify-center",
    actions: "min-w-max grow basis-0 justify-end",
  },
} as const satisfies Record<NavbarAlign, Record<"brand" | "links" | "actions", string>>;

// `responsive` collapses on the Navbar's own width, not the window's:
// the root is a named size container, and the rail appears from the
// DS's `3xl` container step (48rem). A Navbar in a narrow column or a phone
// mockup therefore shows its compact arrangement on any screen.
const COLLAPSE = {
  responsive: {
    rail: "hidden @3xl/navbar:flex",
    compact: "flex @3xl/navbar:hidden",
    panel: "@3xl/navbar:hidden",
  },
  expanded: { rail: "flex", compact: "hidden", panel: "hidden" },
  collapsed: { rail: "hidden", compact: "flex", panel: "" },
} as const satisfies Record<NavbarCollapse, Record<"rail" | "compact" | "panel", string>>;

const OPEN = {
  true: { panel: "flex" },
  false: { panel: "hidden" },
} as const;

export const navbar = tv({
  slots: {
    root: "@container/navbar flex w-full flex-col border-b border-muted bg-navigation-surface font-sans text-body text-foreground",
    // A rail kept open in a column too narrow for it (`collapse="expanded"`)
    // wraps its regions and links onto further rows instead of
    // running past its container.
    rail: [
      "min-h-[var(--reddb-spatial-control-height-lg)] w-full flex-1 flex-wrap items-center gap-[var(--reddb-spatial-gap-lg)]",
      "px-[var(--reddb-spatial-inset-md)]",
      "has-[[data-window-controls]]:pe-0",
    ].join(" "),
    compact: [
      "min-h-[var(--reddb-spatial-control-height-lg)] w-full flex-1 items-center justify-between gap-[var(--reddb-spatial-gap-md)]",
      "px-[var(--reddb-spatial-inset-md)]",
      // A title bar's window buttons reach its end and fill its height.
      "has-[[data-window-controls]]:pe-0",
    ].join(" "),
    brand: "flex items-center gap-[var(--reddb-spatial-gap-md)]",
    logo: "m-0",
    // The product name beside the compact symbol, in the label role.
    product: "min-w-0 truncate text-label font-medium text-foreground",
    leading: "min-w-0",
    links: "m-0 flex min-w-0 list-none flex-wrap items-stretch self-stretch gap-[var(--reddb-spatial-gap-sm)] ps-0",
    item: "flex items-stretch",
    actions: "flex items-center gap-[var(--reddb-spatial-gap-md)] has-[[data-window-controls]]:self-stretch",
    // Destinations in a masthead read as navigation, not as prose links: muted
    // ink, no underline, and the current one wears the shared selection
    // language — neutral surface, full-weight ink, and a 2px ink
    // underline on the rail (a start-edge bar in the stacked panel below).
    // Every link carries the transparent edge so marking one moves nothing.
    link: [
      "inline-flex h-auto min-h-[var(--reddb-spatial-control-height-lg)] w-auto items-center rounded-none border-b-2 border-transparent",
      "px-[var(--reddb-spatial-inset-md)] text-body font-medium leading-tight text-ink-muted no-underline",
      `transition-[transform,scale] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] active:scale-[var(--reddb-motion-press-scale)] reddb-press-reach ${BUTTON_STILL}`,
      "aria-[current]:border-foreground aria-[current]:bg-state-selected aria-[current]:font-medium aria-[current]:text-foreground",
    ].join(" "),
    panelLink: [
      "flex min-h-[var(--reddb-spatial-control-height-md)] w-full items-center justify-start rounded-s-none border-s-2 border-transparent",
      "px-[var(--reddb-spatial-inset-md)] text-body font-medium text-ink-muted no-underline",
      `transition-[transform,scale] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] active:scale-[var(--reddb-motion-press-scale)] reddb-press-reach ${BUTTON_STILL}`,
      "aria-[current]:border-foreground aria-[current]:bg-state-selected aria-[current]:font-medium aria-[current]:text-foreground",
    ].join(" "),
    toggle: "ms-auto shrink-0",
    panel: [
      "w-full flex-col gap-[var(--reddb-spatial-gap-md)] border-t border-muted",
      "px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-md)]",
    ].join(" "),
    panelLinks: "m-0 flex list-none flex-col gap-[var(--reddb-spatial-gap-sm)] ps-0",
  },
  variants: { align: ALIGN, collapse: COLLAPSE, open: OPEN, leading: { true: {} } },
  compoundVariants: [{ align: "start", leading: true, class: { brand: "min-w-0 flex-[1_1_12rem]" } }],
  defaultVariants: { align: "start", collapse: "responsive", open: false },
}, typeRoleMerge);

export type NavbarVariants = VariantProps<typeof navbar>;
