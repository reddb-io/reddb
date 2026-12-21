// Generated from packages/catalogue/specs/base/label.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const labelSpec = tv(
  {
    base: "text-foreground text-label",
  },
  typeRoleMerge,
);

export type LabelSpecVariants = VariantProps<typeof labelSpec>;
