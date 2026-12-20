// Generated from packages/catalogue/specs/base/button.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const buttonSpec = tv(
  {
    base: "inline-flex flex-row items-center justify-center gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-label-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-label-glyph-gap)] rounded-md text-label font-medium",
    variants: {
      size: {
        "3xs": "gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-caption-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-caption-glyph-gap)] px-[var(--reddb-spatial-gap-sm)] min-h-[var(--reddb-spatial-control-height-3xs)] text-caption",
        "2xs": "gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-caption-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-caption-glyph-gap)] px-[var(--reddb-spatial-gap-sm)] min-h-[var(--reddb-spatial-control-height-2xs)] text-caption",
        xs: "gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-caption-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-caption-glyph-gap)] px-[var(--reddb-spatial-gap-md)] min-h-[var(--reddb-spatial-control-height-xs)] text-caption",
        sm: "gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-caption-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-caption-glyph-gap)] px-[var(--reddb-spatial-inset-sm)] min-h-[var(--reddb-spatial-control-height-sm)] text-caption",
        md: "px-[var(--reddb-spatial-inset-md)] min-h-[var(--reddb-spatial-control-height-md)]",
        lg: "px-[var(--reddb-spatial-inset-lg)] min-h-[var(--reddb-spatial-control-height-lg)]",
        xl: "px-[var(--reddb-spatial-inset-lg)] min-h-[var(--reddb-spatial-control-height-xl)]",
        "2xl": "px-[var(--reddb-spatial-inset-lg)] min-h-[var(--reddb-spatial-control-height-2xl)]",
      },
      variant: {
        primary: "bg-primary border border-transparent text-on-primary",
        secondary: "bg-transparent border border-control-edge text-foreground",
        soft: "bg-state-subtle border border-control-edge-subtle text-foreground",
        ghost: "bg-transparent border border-transparent text-ink-muted",
        text: "px-[var(--reddb-spatial-gap-sm)] bg-transparent border border-transparent text-ink-muted",
      },
    },
    defaultVariants: {
      variant: "secondary",
      size: "md",
    },
  },
  typeRoleMerge,
);

export type ButtonSpecVariants = VariantProps<typeof buttonSpec>;

export const BUTTON_SPEC_SIZE_OPTIONS = ["3xs", "2xs", "xs", "sm", "md", "lg", "xl", "2xl"] as const;
export const BUTTON_SPEC_VARIANT_OPTIONS = ["primary", "secondary", "soft", "ghost", "text"] as const;
