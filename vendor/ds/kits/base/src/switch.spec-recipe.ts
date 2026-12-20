// Generated from packages/catalogue/specs/base/switch.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";

export const switchSpec = tv({
  base: "h-[var(--reddb-spatial-control-height-sm)] shrink-0 rounded-full",
});

export type SwitchSpecVariants = VariantProps<typeof switchSpec>;
