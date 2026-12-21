// Generated from packages/catalogue/specs/base/breadcrumbs.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const breadcrumbsSpec = tv(
  {
    slots: {
      root: "text-ink-muted text-caption font-regular",
      list: "flex items-center gap-[var(--reddb-spatial-gap-lg)]",
      item: "flex items-center gap-[var(--reddb-spatial-gap-lg)]",
      current: "text-foreground font-regular",
      link: "text-ink-muted font-regular",
    },
  },
  typeRoleMerge,
);

export type BreadcrumbsSpecVariants = VariantProps<typeof breadcrumbsSpec>;
