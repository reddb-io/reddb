// Generated from packages/catalogue/specs/base/control-group.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";

export const controlGroupSpec = tv({
  base: "flex gap-[var(--reddb-spatial-gap-sm)] min-w-0",
  variants: {
    orientation: {
      horizontal: "flex-row flex-wrap items-center",
      vertical: "flex-col items-stretch",
    },
  },
  defaultVariants: {
    orientation: "horizontal",
  },
});

export type ControlGroupSpecVariants = VariantProps<typeof controlGroupSpec>;

export const CONTROL_GROUP_SPEC_ORIENTATION_OPTIONS = ["horizontal", "vertical"] as const;
