// Generated from packages/catalogue/specs/data/state-timeline.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const stateTimelineSpec = tv(
  {
    slots: {
      root: "flex flex-col min-w-0 w-full text-foreground",
      row: "items-center gap-[var(--reddb-spatial-gap-md)] min-w-0",
      label: "text-ink-muted text-caption font-code truncate",
      track: "w-full rounded-sm bg-elevation-sunken-surface overflow-hidden",
      segment: "items-center rounded-sm text-foreground text-caption font-medium overflow-hidden",
    },
    variants: {
      size: {
        xs: {},
        sm: {},
        md: {},
        lg: {},
      },
    },
    defaultVariants: {
      size: "sm",
    },
  },
  typeRoleMerge,
);

export type StateTimelineSpecVariants = VariantProps<typeof stateTimelineSpec>;

export const STATE_TIMELINE_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
