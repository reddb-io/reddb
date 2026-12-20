// Generated from packages/catalogue/specs/base/fieldset.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const fieldsetSpec = tv(
  {
    slots: {
      root: "grid gap-[var(--reddb-spatial-layout-gap-sm)] p-0 min-w-0 border-0",
      legend: "text-foreground text-label",
    },
  },
  typeRoleMerge,
);

export type FieldsetSpecVariants = VariantProps<typeof fieldsetSpec>;
