// Generated from packages/catalogue/specs/base/checkbox.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";

export const checkboxSpec = tv({
  slots: {
    root: "size-[var(--reddb-spatial-control-height-sm)] shrink-0",
    box: "size-[var(--reddb-spatial-icon-size-md)] rounded-sm bg-elevation-base-surface border border-control-edge",
  },
});

export type CheckboxSpecVariants = VariantProps<typeof checkboxSpec>;
