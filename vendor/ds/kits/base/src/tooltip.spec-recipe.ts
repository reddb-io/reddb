// Generated from packages/catalogue/specs/base/tooltip.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const tooltipSpec = tv(
  {
    base: "flex items-center px-[var(--reddb-spatial-inset-sm)] min-h-[var(--reddb-spatial-control-height-sm)] rounded-md bg-elevation-overlay-surface border border-elevation-overlay-border text-foreground text-caption",
  },
  typeRoleMerge,
);

export type TooltipSpecVariants = VariantProps<typeof tooltipSpec>;
