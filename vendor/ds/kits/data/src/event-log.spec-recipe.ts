// Generated from packages/catalogue/specs/data/event-log.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const eventLogSpec = tv(
  {
    slots: {
      root: "flex flex-col min-w-0 w-full text-foreground",
      header: "flex flex-row flex-wrap items-baseline justify-between gap-[var(--reddb-spatial-gap-md)]",
      title: "text-body font-medium",
      scroll: "min-w-0 w-full rounded-md bg-elevation-base-surface border border-muted",
      row: "flex flex-col gap-[var(--reddb-spatial-gap-sm)] min-h-[var(--reddb-spatial-control-height-md)] min-w-0 w-full text-caption",
      meta: "flex flex-row gap-[var(--reddb-spatial-gap-md)] min-w-0 text-ink-muted",
      message: "min-w-0 text-foreground truncate",
      line: "flex flex-row items-center gap-[var(--reddb-spatial-gap-md)] px-[var(--reddb-spatial-gap-md)] min-h-[var(--reddb-spatial-control-height-md)] min-w-0 w-full text-caption",
      tag: "shrink-0 text-ink-muted font-medium truncate",
      summary: "min-w-0 flex-1 text-foreground truncate",
      figure: "shrink-0 text-ink-muted font-code numeric text-end",
    },
    variants: {
      size: {
        xs: {
          row: "gap-0 min-h-[var(--reddb-spatial-row-2xs)]",
          line: "min-h-[var(--reddb-spatial-row-2xs)]",
        },
        sm: {
          row: "gap-0 min-h-[var(--reddb-spatial-row-xs)]",
          line: "min-h-[var(--reddb-spatial-row-xs)]",
        },
        md: {
          row: "min-h-[var(--reddb-spatial-control-height-md)]",
          line: "min-h-[var(--reddb-spatial-control-height-md)]",
        },
        lg: {
          row: "min-h-[var(--reddb-spatial-control-height-lg)]",
          line: "min-h-[var(--reddb-spatial-control-height-lg)]",
        },
      },
      framed: {
        true: {},
        false: {
          scroll: "rounded-none bg-transparent border-0",
        },
      },
      fill: {
        true: {
          root: "min-h-0 h-full",
          scroll: "min-h-0 flex-1",
        },
        false: {},
      },
      dividers: {
        true: {
          row: "border-b border-muted",
          line: "border-b border-muted",
        },
        false: {},
      },
      last: {
        true: {},
        false: {},
      },
      timePosition: {
        leading: {},
        trailing: {},
      },
    },
    compoundVariants: [
      {
        dividers: true,
        last: true,
        class: {
          row: "border-0",
          line: "border-0",
        },
      },
    ],
    defaultVariants: {
      size: "md",
      framed: true,
      fill: false,
      dividers: false,
      last: false,
      timePosition: "trailing",
    },
  },
  typeRoleMerge,
);

export type EventLogSpecVariants = VariantProps<typeof eventLogSpec>;

export const EVENT_LOG_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
export const EVENT_LOG_SPEC_TIME_POSITION_OPTIONS = ["leading", "trailing"] as const;
