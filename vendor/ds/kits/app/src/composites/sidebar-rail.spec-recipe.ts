// Generated from packages/catalogue/specs/app/sidebar-rail.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const sidebarRailSpec = tv(
  {
    slots: {
      root: "flex flex-col items-center gap-[var(--reddb-spatial-gap-sm)] px-[var(--reddb-spatial-gap-sm)] py-[var(--reddb-spatial-inset-sm)] h-full shrink-0 bg-elevation-sunken-surface text-foreground",
      region: "flex flex-col items-center gap-[var(--reddb-spatial-gap-md)] w-full shrink-0",
      list: "flex flex-col items-center gap-[var(--reddb-spatial-gap-md)] w-full",
      item: "inline-flex items-center justify-center shrink-0 rounded-md text-ink-muted text-label transition-[transform,scale] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] active:scale-[var(--reddb-motion-press-scale)] reddb-press-reach",
      current: "bg-state-selected text-foreground",
      glyph: "size-[var(--reddb-spatial-icon-size-xl)]",
      currentGlyph: "",
      label: "text-ink-muted text-caption",
    },
    variants: {
      size: {
        xs: {
          root: "w-[calc(max(calc(var(--reddb-composition-rail-unit-xs,var(--reddb-spatial-control-height-xs))+2*var(--reddb-spatial-inset-sm)),calc(var(--reddb-spatial-target-min)+2*var(--reddb-spatial-gap-sm)))+1px)]",
        },
        sm: {
          root: "w-[calc(max(calc(var(--reddb-composition-rail-unit-sm,var(--reddb-spatial-control-height-sm))+2*var(--reddb-spatial-inset-sm)),calc(var(--reddb-spatial-target-min)+2*var(--reddb-spatial-gap-sm)))+1px)]",
        },
        md: {
          root: "w-[calc(max(calc(var(--reddb-composition-rail-unit-md,var(--reddb-spatial-control-height-md))+2*var(--reddb-spatial-inset-sm)),calc(var(--reddb-spatial-target-min)+2*var(--reddb-spatial-gap-sm)))+1px)]",
        },
        lg: {
          root: "w-[calc(max(calc(var(--reddb-composition-rail-unit-lg,var(--reddb-spatial-control-height-lg))+2*var(--reddb-spatial-inset-sm)),calc(var(--reddb-spatial-target-min)+2*var(--reddb-spatial-gap-sm)))+1px)]",
        },
      },
      indicator: {
        bar: {},
        tint: {
          current: "bg-elevation-raised-surface",
          currentGlyph: "text-primary reddb-mark",
        },
      },
      labelled: {
        false: {},
        true: {
          region: "gap-[var(--reddb-spatial-gap-lg)]",
          list: "gap-[var(--reddb-spatial-gap-lg)]",
          item: "flex-col gap-[var(--reddb-spatial-gap-sm)] px-[var(--reddb-spatial-gap-sm)] py-[var(--reddb-spatial-gap-sm)] w-full",
        },
      },
    },
    compoundVariants: [
      {
        labelled: false,
        size: "xs",
        class: {
          item: "size-[var(--reddb-spatial-control-height-sm)]",
          glyph: "size-[var(--reddb-spatial-icon-size-md)]",
        },
      },
      {
        labelled: false,
        size: "sm",
        class: {
          item: "size-[var(--reddb-spatial-control-height-md)]",
          glyph: "size-[var(--reddb-spatial-icon-size-lg)]",
        },
      },
      {
        labelled: false,
        size: "md",
        class: {
          item: "size-[var(--reddb-spatial-control-height-lg)]",
        },
      },
      {
        labelled: false,
        size: "lg",
        class: {
          item: "size-[var(--reddb-spatial-control-height-xl)]",
        },
      },
      {
        labelled: false,
        indicator: "tint",
        size: "xs",
        class: {
          item: "size-[calc(max(calc(var(--reddb-composition-rail-unit-xs,var(--reddb-spatial-control-height-xs))+2*var(--reddb-spatial-inset-sm)),calc(var(--reddb-spatial-target-min)+2*var(--reddb-spatial-gap-sm)))-2*var(--reddb-spatial-gap-md))]",
        },
      },
      {
        labelled: false,
        indicator: "tint",
        size: "sm",
        class: {
          item: "size-[calc(max(calc(var(--reddb-composition-rail-unit-sm,var(--reddb-spatial-control-height-sm))+2*var(--reddb-spatial-inset-sm)),calc(var(--reddb-spatial-target-min)+2*var(--reddb-spatial-gap-sm)))-2*var(--reddb-spatial-gap-md))]",
        },
      },
      {
        labelled: false,
        indicator: "tint",
        size: "md",
        class: {
          item: "size-[calc(max(calc(var(--reddb-composition-rail-unit-md,var(--reddb-spatial-control-height-md))+2*var(--reddb-spatial-inset-sm)),calc(var(--reddb-spatial-target-min)+2*var(--reddb-spatial-gap-sm)))-2*var(--reddb-spatial-gap-md))]",
        },
      },
      {
        labelled: false,
        indicator: "tint",
        size: "lg",
        class: {
          item: "size-[calc(max(calc(var(--reddb-composition-rail-unit-lg,var(--reddb-spatial-control-height-lg))+2*var(--reddb-spatial-inset-sm)),calc(var(--reddb-spatial-target-min)+2*var(--reddb-spatial-gap-sm)))-2*var(--reddb-spatial-gap-md))]",
        },
      },
    ],
    defaultVariants: {
      size: "md",
      indicator: "bar",
      labelled: false,
    },
  },
  typeRoleMerge,
);

export type SidebarRailSpecVariants = VariantProps<typeof sidebarRailSpec>;

export const SIDEBAR_RAIL_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
export const SIDEBAR_RAIL_SPEC_INDICATOR_OPTIONS = ["bar", "tint"] as const;
