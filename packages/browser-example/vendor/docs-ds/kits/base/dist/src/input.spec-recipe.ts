// Generated from packages/catalogue/specs/base/input.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";

export const inputSpec = tv({
  base: "flex items-center w-full rounded-md border border-control-edge",
  variants: {
    size: {
      "3xs": "px-[var(--reddb-spatial-gap-sm)] min-h-[var(--reddb-spatial-control-height-3xs)]",
      "2xs": "px-[var(--reddb-spatial-gap-sm)] min-h-[var(--reddb-spatial-control-height-2xs)]",
      xs: "px-[var(--reddb-spatial-gap-md)] min-h-[var(--reddb-spatial-control-height-xs)]",
      sm: "px-[var(--reddb-spatial-inset-sm)] min-h-[var(--reddb-spatial-control-height-sm)]",
      md: "px-[var(--reddb-spatial-inset-md)] min-h-[var(--reddb-spatial-control-height-md)]",
      lg: "px-[var(--reddb-spatial-inset-lg)] min-h-[var(--reddb-spatial-control-height-lg)]",
      xl: "px-[var(--reddb-spatial-inset-lg)] min-h-[var(--reddb-spatial-control-height-xl)]",
      "2xl": "px-[var(--reddb-spatial-inset-lg)] min-h-[var(--reddb-spatial-control-height-2xl)]",
    },
    variant: {
      outline: "",
      filled: "bg-muted border border-control-edge-subtle",
    },
    flush: {
      false: "",
      true: "",
    },
  },
  compoundVariants: [
    {
      flush: true,
      variant: "outline",
      class: "px-0 bg-transparent border border-transparent",
    },
    {
      flush: true,
      variant: "filled",
      class: "px-0 bg-transparent border border-transparent",
    },
  ],
  defaultVariants: {
    size: "md",
    variant: "outline",
    flush: false,
  },
});

export type InputSpecVariants = VariantProps<typeof inputSpec>;

export const INPUT_SPEC_SIZE_OPTIONS = ["3xs", "2xs", "xs", "sm", "md", "lg", "xl", "2xl"] as const;
export const INPUT_SPEC_VARIANT_OPTIONS = ["outline", "filled"] as const;
