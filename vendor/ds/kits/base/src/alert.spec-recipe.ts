// Generated from packages/catalogue/specs/base/alert.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const alertSpec = tv(
  {
    base: "rounded-md border border-transparent",
    variants: {
      size: {
        xs: "px-[var(--reddb-spatial-gap-md)] py-[var(--reddb-spatial-gap-sm)] text-caption",
        sm: "px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-gap-md)] text-label",
        md: "px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-sm)] text-body",
        lg: "px-[var(--reddb-spatial-inset-lg)] py-[var(--reddb-spatial-inset-md)] text-body",
      },
    },
    defaultVariants: {
      size: "md",
    },
  },
  typeRoleMerge,
);

export type AlertSpecVariants = VariantProps<typeof alertSpec>;

export const ALERT_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
