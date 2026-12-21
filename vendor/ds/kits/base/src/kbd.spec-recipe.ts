// Generated from packages/catalogue/specs/base/kbd.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const kbdSpec = tv(
  {
    base: "inline-flex items-center justify-center rounded-sm bg-transparent border border-muted text-foreground text-caption font-code",
    variants: {
      size: {
        xs: "h-[var(--reddb-spatial-control-height-3xs)]",
        sm: "h-[var(--reddb-spatial-control-height-2xs)]",
        md: "h-[var(--reddb-spatial-control-height-xs)]",
        lg: "h-[var(--reddb-spatial-control-height-sm)]",
      },
    },
    defaultVariants: {
      size: "md",
    },
  },
  typeRoleMerge,
);

export type KbdSpecVariants = VariantProps<typeof kbdSpec>;

export const KBD_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
