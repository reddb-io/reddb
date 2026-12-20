// Generated from packages/catalogue/specs/base/tabs.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const tabsSpec = tv(
  {
    slots: {
      root: "flex flex-col min-w-0 w-full",
      inner: "flex flex-col min-w-0",
      header: "flex flex-row flex-wrap items-center gap-[var(--reddb-spatial-gap-sm)] min-w-0",
      list: "flex flex-row flex-wrap gap-[var(--reddb-spatial-gap-sm)]",
      trigger: "justify-center",
      group: "py-[var(--reddb-spatial-gap-sm)] text-ink-subtle text-eyebrow",
      content: "py-[var(--reddb-spatial-inset-md)] text-foreground",
    },
    variants: {
      size: {
        "3xs": {
          list: "min-h-[var(--reddb-spatial-control-height-3xs)]",
          trigger: "gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-caption-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-caption-glyph-gap)] px-[var(--reddb-spatial-gap-sm)] min-h-[var(--reddb-spatial-control-height-3xs)] text-caption",
          group: "px-[var(--reddb-spatial-gap-sm)]",
        },
        "2xs": {
          list: "min-h-[var(--reddb-spatial-control-height-2xs)]",
          trigger: "gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-caption-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-caption-glyph-gap)] px-[var(--reddb-spatial-gap-sm)] min-h-[var(--reddb-spatial-control-height-2xs)] text-caption",
          group: "px-[var(--reddb-spatial-gap-sm)]",
        },
        xs: {
          list: "min-h-[var(--reddb-spatial-control-height-xs)]",
          trigger: "gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-caption-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-caption-glyph-gap)] px-[var(--reddb-spatial-gap-md)] min-h-[var(--reddb-spatial-control-height-xs)] text-caption",
          group: "px-[var(--reddb-spatial-gap-md)]",
        },
        sm: {
          list: "min-h-[var(--reddb-spatial-control-height-sm)]",
          trigger: "gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-caption-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-caption-glyph-gap)] px-[var(--reddb-spatial-inset-sm)] min-h-[var(--reddb-spatial-control-height-sm)] text-caption",
          group: "px-[var(--reddb-spatial-inset-sm)]",
        },
        md: {
          list: "min-h-[var(--reddb-spatial-control-height-md)]",
          trigger: "gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-label-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-label-glyph-gap)] px-[var(--reddb-spatial-inset-md)] min-h-[var(--reddb-spatial-control-height-md)] text-label",
          group: "px-[var(--reddb-spatial-inset-md)]",
        },
        lg: {
          list: "min-h-[var(--reddb-spatial-control-height-lg)]",
          trigger: "gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-label-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-label-glyph-gap)] px-[var(--reddb-spatial-inset-lg)] min-h-[var(--reddb-spatial-control-height-lg)] text-label",
          group: "px-[var(--reddb-spatial-inset-lg)]",
        },
        xl: {
          list: "min-h-[var(--reddb-spatial-control-height-xl)]",
          trigger: "gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-label-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-label-glyph-gap)] px-[var(--reddb-spatial-inset-lg)] min-h-[var(--reddb-spatial-control-height-xl)] text-label",
          group: "px-[var(--reddb-spatial-inset-lg)]",
        },
        "2xl": {
          list: "min-h-[var(--reddb-spatial-control-height-2xl)]",
          trigger: "gap-[var(--reddb-glyph-gap)] [--reddb-glyph-size:var(--reddb-type-label-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-label-glyph-gap)] px-[var(--reddb-spatial-inset-lg)] min-h-[var(--reddb-spatial-control-height-2xl)] text-label",
          group: "px-[var(--reddb-spatial-inset-lg)]",
        },
      },
      fill: {
        true: {
          root: "min-h-0 h-full",
          inner: "min-h-0 flex-1",
          content: "min-h-0 flex-1 overflow-auto",
        },
        false: {},
      },
      variant: {
        underline: {
          trigger: "",
        },
        text: {
          trigger: "",
        },
      },
      orientation: {
        horizontal: {
          list: "",
        },
        vertical: {
          inner: "flex-row items-stretch",
          list: "flex-col items-stretch gap-0",
          trigger: "justify-start",
          content: "px-[var(--reddb-spatial-inset-md)]",
        },
      },
    },
    compoundVariants: [
      {
        orientation: "vertical",
        size: "3xs",
        class: {
          trigger: "px-[var(--reddb-spatial-inset-md)]",
          group: "px-[var(--reddb-spatial-inset-md)]",
        },
      },
      {
        orientation: "vertical",
        size: "2xs",
        class: {
          trigger: "px-[var(--reddb-spatial-inset-md)] min-h-[var(--reddb-spatial-row-2xs)]",
          group: "px-[var(--reddb-spatial-inset-md)]",
        },
      },
      {
        orientation: "vertical",
        size: "xs",
        class: {
          trigger: "px-[var(--reddb-spatial-inset-md)] min-h-[var(--reddb-spatial-row-xs)]",
          group: "px-[var(--reddb-spatial-inset-md)]",
        },
      },
      {
        orientation: "vertical",
        size: "sm",
        class: {
          trigger: "px-[var(--reddb-spatial-inset-md)] min-h-[var(--reddb-spatial-row-sm)]",
          group: "px-[var(--reddb-spatial-inset-md)]",
        },
      },
      {
        orientation: "vertical",
        size: "md",
        class: {
          trigger: "min-h-[var(--reddb-spatial-row-md)]",
        },
      },
    ],
    defaultVariants: {
      size: "sm",
      fill: false,
      variant: "underline",
      orientation: "horizontal",
    },
  },
  typeRoleMerge,
);

export type TabsSpecVariants = VariantProps<typeof tabsSpec>;

export const TABS_SPEC_SIZE_OPTIONS = ["3xs", "2xs", "xs", "sm", "md", "lg", "xl", "2xl"] as const;
export const TABS_SPEC_VARIANT_OPTIONS = ["underline", "text"] as const;
export const TABS_SPEC_ORIENTATION_OPTIONS = ["horizontal", "vertical"] as const;
