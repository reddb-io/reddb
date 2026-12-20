// Generated from packages/catalogue/specs/base/badge.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const badgeSpec = tv(
  {
    base: "inline-flex flex-row items-center justify-center gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-caption-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-caption-glyph-gap)] rounded-md border border-transparent text-caption font-medium",
    variants: {
      size: {
        "3xs": "px-[var(--reddb-spatial-gap-sm)] min-h-[var(--reddb-spatial-control-height-3xs)] rounded-sm",
        "2xs": "px-[var(--reddb-spatial-gap-md)] min-h-[var(--reddb-spatial-control-height-2xs)]",
        xs: "px-[var(--reddb-spatial-gap-md)] min-h-[var(--reddb-spatial-control-height-xs)]",
        sm: "px-[var(--reddb-spatial-gap-md)] min-h-[var(--reddb-spatial-control-height-sm)]",
        md: "gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-label-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-label-glyph-gap)] px-[var(--reddb-spatial-inset-sm)] min-h-[var(--reddb-spatial-control-height-md)] text-label",
        lg: "gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-label-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-label-glyph-gap)] px-[var(--reddb-spatial-inset-md)] min-h-[var(--reddb-spatial-control-height-lg)] text-label",
        xl: "gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-label-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-label-glyph-gap)] px-[var(--reddb-spatial-inset-lg)] min-h-[var(--reddb-spatial-control-height-xl)] text-label",
        "2xl": "gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-label-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-label-glyph-gap)] px-[var(--reddb-spatial-inset-lg)] min-h-[var(--reddb-spatial-control-height-2xl)] text-label",
      },
      variant: {
        tinted: "",
        filled: "",
        outline: "",
        neutral: "",
        text: "px-0 border-0",
      },
    },
    defaultVariants: {
      size: "2xs",
      variant: "tinted",
    },
  },
  typeRoleMerge,
);

export type BadgeSpecVariants = VariantProps<typeof badgeSpec>;

export const BADGE_SPEC_SIZE_OPTIONS = ["3xs", "2xs", "xs", "sm", "md", "lg", "xl", "2xl"] as const;
export const BADGE_SPEC_VARIANT_OPTIONS = ["tinted", "filled", "outline", "neutral", "text"] as const;
