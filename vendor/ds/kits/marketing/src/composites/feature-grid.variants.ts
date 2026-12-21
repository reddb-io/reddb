import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import { featureGridSpec } from "./feature-grid.spec-recipe";

/**
 * Token-only appearance for configured feature claims.
 *
 * The Spec (feature-grid.spec.json) owns the geometry and the `size` scale:
 * the gap between cards, each card's inset, the rhythm inside it and the title
 * role. Every size, weight and tracking is a Theme type role: a card's title
 * is the heading role and its claim the body role; the dense variant sets its
 * title as body copy and its claim as an eyebrow. The columns step on the
 * grid's own width through Base GridList.
 */
export const featureGrid = tv({
  extend: featureGridSpec,
  slots: {
    root: "list-none",
    card: "h-full",
    badge: "grid h-[var(--reddb-spatial-control-height-lg)] w-[var(--reddb-spatial-control-height-lg)] shrink-0 place-items-center border border-muted bg-state-subtle font-code text-eyebrow text-foreground",
    icon: "text-primary-text",
    title: "m-0",
    description: "m-0",
  },
  variants: {
    variant: {
      cards: {},
      compact: {
        card: "rounded-none",
        description: "uppercase",
      },
    },
  },
  defaultVariants: { variant: "cards", size: "md" },
}, typeRoleMerge);

export type FeatureGridVariants = VariantProps<typeof featureGrid>;
