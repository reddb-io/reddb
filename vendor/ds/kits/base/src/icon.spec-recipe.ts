// Generated from packages/catalogue/specs/base/icon.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";

export const iconSpec = tv({
  base: "",
  variants: {
    size: {
      xs: "size-[var(--reddb-type-caption-glyph-size)]",
      sm: "size-[var(--reddb-spatial-icon-size-sm)]",
      md: "size-[var(--reddb-spatial-icon-size-md)]",
      lg: "size-[var(--reddb-spatial-icon-size-lg)]",
      text: "size-[var(--reddb-glyph-size,1em)]",
    },
  },
  defaultVariants: {
    size: "md",
  },
});

export type IconSpecVariants = VariantProps<typeof iconSpec>;

export const ICON_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg", "text"] as const;
