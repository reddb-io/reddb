// Generated from packages/catalogue/specs/base/stack.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";

export const stackSpec = tv({
  base: "flex min-w-0",
  variants: {
    direction: {
      column: "flex-col",
      row: "flex-row",
    },
    gap: {
      none: "gap-0",
      sm: "gap-[var(--reddb-spatial-gap-sm)]",
      md: "gap-[var(--reddb-spatial-gap-md)]",
      lg: "gap-[var(--reddb-spatial-gap-lg)]",
      "layout-sm": "gap-[var(--reddb-spatial-layout-gap-sm)]",
      "layout-md": "gap-[var(--reddb-spatial-layout-gap-md)]",
      "layout-lg": "gap-[var(--reddb-spatial-layout-gap-lg)]",
      section: "gap-[var(--reddb-spatial-section-gap)]",
    },
    align: {
      stretch: "",
      start: "items-start",
      center: "items-center",
      end: "items-end",
      baseline: "items-baseline",
    },
    justify: {
      start: "",
      center: "justify-center",
      end: "justify-end",
      between: "justify-between",
    },
    wrap: {
      false: "",
      true: "flex-wrap",
    },
  },
  defaultVariants: {
    direction: "column",
    gap: "layout-md",
    align: "stretch",
    justify: "start",
    wrap: false,
  },
});

export type StackSpecVariants = VariantProps<typeof stackSpec>;

export const STACK_SPEC_DIRECTION_OPTIONS = ["column", "row"] as const;
export const STACK_SPEC_GAP_OPTIONS = ["none", "sm", "md", "lg", "layout-sm", "layout-md", "layout-lg", "section"] as const;
export const STACK_SPEC_ALIGN_OPTIONS = ["stretch", "start", "center", "end", "baseline"] as const;
export const STACK_SPEC_JUSTIFY_OPTIONS = ["start", "center", "end", "between"] as const;
