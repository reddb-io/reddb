// Generated from packages/catalogue/specs/base/textarea.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";

export const textareaSpec = tv({
  base: "flex px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-sm)] min-h-[var(--reddb-spatial-control-height-lg)] w-full rounded-md border border-control-edge text-foreground",
});

export type TextareaSpecVariants = VariantProps<typeof textareaSpec>;
