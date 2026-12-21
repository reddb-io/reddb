// Generated from packages/catalogue/specs/base/pagination.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";

export const paginationSpec = tv({
  slots: {
    root: "text-foreground",
    list: "flex items-center gap-[var(--reddb-spatial-gap-sm)]",
    page: "inline-flex items-center justify-center px-[var(--reddb-spatial-inset-sm)] h-[var(--reddb-spatial-control-height-sm)] rounded-md border border-control-edge",
  },
});

export type PaginationSpecVariants = VariantProps<typeof paginationSpec>;
