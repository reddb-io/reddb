// Generated from packages/catalogue/specs/app/page-heading.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const pageHeadingSpec = tv(
  {
    slots: {
      root: "flex flex-wrap items-end justify-between gap-[var(--reddb-spatial-gap-lg)] pb-[var(--reddb-spatial-inset-md)] bg-transparent border-b border-elevation-sunken-border",
      identity: "flex flex-col gap-[var(--reddb-spatial-gap-sm)] min-w-0 flex-1 basis-[var(--reddb-container-xs)]",
      context: "text-ink-muted text-body",
      title: "text-title",
      description: "text-ink-muted text-body",
      actions: "flex flex-wrap items-center gap-[var(--reddb-spatial-gap-md)]",
    },
  },
  typeRoleMerge,
);

export type PageHeadingSpecVariants = VariantProps<typeof pageHeadingSpec>;
