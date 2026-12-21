// Generated from packages/catalogue/specs/base/drawer.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const drawerSpec = tv(
  {
    base: "gap-[var(--reddb-spatial-gap-lg)] p-[var(--reddb-spatial-inset-lg)] rounded-none bg-elevation-overlay-surface border border-elevation-overlay-border text-foreground text-body",
  },
  typeRoleMerge,
);

export type DrawerSpecVariants = VariantProps<typeof drawerSpec>;
