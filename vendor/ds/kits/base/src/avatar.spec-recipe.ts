// Generated from packages/catalogue/specs/base/avatar.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const avatarSpec = tv(
  {
    slots: {
      root: "inline-flex rounded-full bg-muted text-foreground overflow-hidden",
      fallback: "flex items-center justify-center font-medium",
    },
    variants: {
      size: {
        xs: {
          root: "size-[var(--reddb-spatial-control-height-xs)] text-caption",
        },
        sm: {
          root: "size-[var(--reddb-spatial-control-height-sm)] text-caption",
        },
        md: {
          root: "size-[var(--reddb-spatial-control-height-md)] text-label",
        },
        lg: {
          root: "size-[var(--reddb-spatial-control-height-lg)] text-body",
        },
      },
    },
    defaultVariants: {
      size: "md",
    },
  },
  typeRoleMerge,
);

export type AvatarSpecVariants = VariantProps<typeof avatarSpec>;

export const AVATAR_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
