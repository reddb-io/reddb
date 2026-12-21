import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";

/**
 * A wider structural surface over Base navigation primitives' canonical appearance.
 *
 * The default variant's class lands on NavigationMenu's flyout: an overlay of
 * the site header that escapes every container it is declared in, so the
 * viewport is the only width it can measure. That one viewport step is page
 * chrome: below `sm` (40rem) a flyout keeps its 20rem floor,
 * above it the floor widens to the `xl` measure.
 *
 * The mega variant is laid out in its header, so it is a size container and
 * steps its link groups on its own width.
 */
export const megamenu = tv({
  variants: {
    variant: {
      default: {},
      mega: "@container/megamenu w-full max-w-none",
    },
    orientation: {
      horizontal: "",
      // Stacked in a narrow panel, a section's links and the link columns take
      // the panel's measure instead of a flyout's, so nothing runs past it.
      vertical: "w-full min-w-0 max-w-none",
    },
  },
  compoundVariants: [
    // Page chrome: the flyout overlay measures the viewport.
    { variant: "default", orientation: "horizontal", class: "min-w-80 sm:min-w-xl" },
  ],
  defaultVariants: { variant: "default", orientation: "horizontal" },
});

/** Internal regions used only when Megamenu owns the mega link grid. */
export const megamenuLayout = tv({
  slots: {
    groups: "grid gap-[var(--reddb-spatial-layout-gap-md)]",
    group: "min-w-0",
    groupLabel: "mb-[var(--reddb-spatial-layout-gap-sm)] text-eyebrow uppercase text-ink-muted",
    links: "grid list-none gap-[var(--reddb-spatial-gap-sm)]",
    // Rest, hover, pressed and focus: the quiet-control contract (wave 6A).
    link: "block rounded-md p-[var(--reddb-spatial-inset-sm)] text-foreground",
    description: "mt-1 block text-caption text-ink-muted",
    action: "mt-[var(--reddb-spatial-layout-gap-md)] border-t border-muted pt-[var(--reddb-spatial-inset-md)]",
  },
  variants: {
    orientation: {
      horizontal: { groups: "@xl/megamenu:grid-cols-2 @3xl/megamenu:grid-cols-3" },
      // One column: the groups stack in the order they are configured.
      vertical: {},
    },
  },
  defaultVariants: { orientation: "horizontal" },
}, typeRoleMerge);

export type MegamenuVariants = VariantProps<typeof megamenu>;
