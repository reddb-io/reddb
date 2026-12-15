// NavItem's styling. See button.variants.ts for the split, the colour rule and
// the spatial rule.
//
// The active state wears the shared selection language (DESIGN.md,
// "Interactive states"): a neutral surface, full-weight foreground ink, and a
// 2px ink bar on the start edge. Ink, not the Brand red (wave 6A): the red bar
// on the selected surface measured 2.49-3.01:1 on the light grounds, under
// WCAG 1.4.11's 3:1, so the whole selection language moved to ink. Its width
// is a plain border width, like every other rule the Kits draw. Every item
// carries the same edge, transparent until it is current, so moving the
// current page shifts nothing.
//
// A horizontal rail of items (BottomNavigation) moves the bar to the edge it
// sits against through its own slot class.
//
// Opacity is doing the work an extra surface token would otherwise do, which
// is the same choice button.variants.ts made and for the same reason: the
// Tokens Layer ships no second surface yet.

import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";

// Current-ness is `current` on an item (ADR 0026), as on the Base Navbar's
// links; `active` is its one-release alias, in the recipe as on the component.
const CURRENT = {
  /** Where you are. */
  true: { root: "border-foreground bg-state-selected font-medium text-foreground" },
  /** Everywhere else you could go. */
  // Rest, hover, pressed and focus come from the quiet-control contract the
  // component wraps this slot in (wave 6A).
  false: { root: "border-transparent bg-transparent text-ink-muted" },
} as const;

const DISABLED = {
  /** Present, visibly unavailable, and unreachable by pointer or by tab. */
  true: { root: "pointer-events-none opacity-50" },
  false: { root: "" },
} as const;

export const navItem = tv({
  slots: {
    // Focus is the ink focus outline every DS control draws (ADR 0023).
    root: "inline-flex w-full items-center gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-label-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-label-glyph-gap)] rounded-s-none rounded-e-md border-s-2 min-h-[var(--reddb-spatial-control-height-md)] px-[var(--reddb-spatial-inset-sm)] text-body leading-tight transition-[transform,scale] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] active:scale-[var(--reddb-motion-press-scale)] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus",
    icon: "order-first shrink-0",
    label: "max-w-full truncate",
    trailing: "ms-auto shrink-0",
  },
  variants: {
    current: CURRENT,
    disabled: DISABLED,
  },
  defaultVariants: { current: false, disabled: false },
}, typeRoleMerge);

export type NavItemVariants = VariantProps<typeof navItem>;
