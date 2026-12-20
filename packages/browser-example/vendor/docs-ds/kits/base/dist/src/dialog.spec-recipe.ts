// Generated from packages/catalogue/specs/base/dialog.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const dialogSpec = tv(
  {
    slots: {
      root: "gap-[var(--reddb-spatial-gap-lg)] p-[var(--reddb-spatial-inset-lg)] rounded-lg bg-elevation-overlay-surface border border-elevation-overlay-border text-foreground text-body",
      header: "flex flex-col gap-[var(--reddb-spatial-gap-sm)] min-w-0",
      title: "text-foreground text-heading",
      description: "text-ink-muted text-body",
      body: "min-w-0",
      actions: "flex flex-row flex-wrap items-center justify-end gap-[var(--reddb-spatial-gap-md)]",
    },
  },
  typeRoleMerge,
);

export type DialogSpecVariants = VariantProps<typeof dialogSpec>;
