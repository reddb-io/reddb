// Generated from packages/catalogue/specs/base/popover.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";

export const popoverSpec = tv({
  base: "p-[var(--reddb-spatial-inset-md)] rounded-lg bg-elevation-overlay-surface border border-elevation-overlay-border",
});

export type PopoverSpecVariants = VariantProps<typeof popoverSpec>;
