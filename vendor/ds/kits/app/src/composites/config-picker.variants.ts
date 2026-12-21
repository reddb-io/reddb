import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";

export const configPicker = tv(
  {
    slots: {
      root: "relative inline-flex max-w-full",
      trigger: "inline-flex min-h-[max(var(--reddb-spatial-control-height-sm),var(--reddb-spatial-target-min))] max-w-full cursor-pointer items-center gap-[var(--reddb-type-caption-glyph-gap)] rounded-md px-[var(--reddb-spatial-inset-sm)] text-caption font-medium text-foreground transition-none hover:bg-state-hover focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus",
      triggerLabel: "truncate font-medium text-foreground",
      triggerDetail: "truncate text-ink-muted",
      triggerChevron: "size-[var(--reddb-type-caption-glyph-size)] shrink-0 text-ink-muted transition-transform duration-[var(--reddb-motion-press-duration)]",
      panel: "absolute start-0 z-[var(--reddb-layer-dropdown)] flex min-w-80 max-w-[min(24rem,calc(100vw-2rem))] flex-col rounded-lg border border-elevation-overlay-border bg-elevation-overlay-surface p-[var(--reddb-spatial-gap-sm)] text-elevation-overlay-foreground shadow-elevation-overlay",
      headingRow: "flex items-center justify-between px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-gap-sm)]",
      heading: "text-caption font-medium text-ink-muted",
      searchWrap: "px-[var(--reddb-spatial-gap-sm)] pb-[var(--reddb-spatial-gap-sm)]",
      list: "flex max-h-72 flex-col gap-0.5 overflow-y-auto",
      groupHeading: "px-[var(--reddb-spatial-inset-sm)] pt-[var(--reddb-spatial-gap-sm)] pb-0.5 text-caption font-medium uppercase tracking-wide text-ink-muted",
      itemRow: "flex w-full items-center justify-between gap-[var(--reddb-spatial-gap-md)] rounded-md px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-gap-sm)] text-left text-caption transition-[transform,scale] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] hover:bg-state-hover active:scale-[var(--reddb-motion-press-scale)] reddb-press-reach focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus",
      itemLeading: "flex min-w-0 flex-1 items-center gap-[var(--reddb-spatial-gap-sm)]",
      itemLabel: "truncate text-foreground",
      itemDetail: "shrink-0 text-ink-muted",
      itemInfo: "inline-flex size-4 shrink-0 items-center justify-center rounded-full border border-muted text-caption text-ink-muted",
      itemTrailing: "inline-flex shrink-0 items-center gap-[var(--reddb-spatial-gap-sm)] text-ink-muted",
      iconSlot: "inline-flex size-4 shrink-0 items-center justify-center font-code text-caption",
      empty: "px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-md)] text-center text-caption text-ink-muted",
      footer: "mt-[var(--reddb-spatial-gap-sm)] border-t border-muted pt-[var(--reddb-spatial-gap-sm)]",
      flyout: "absolute z-[var(--reddb-layer-dropdown)] flex min-w-56 flex-col gap-0.5 rounded-lg border border-elevation-overlay-border bg-elevation-overlay-surface p-[var(--reddb-spatial-gap-sm)] text-elevation-overlay-foreground shadow-elevation-overlay",
      metricsFlyout: "absolute z-[var(--reddb-layer-dropdown)] flex min-w-72 flex-col gap-[var(--reddb-spatial-gap-md)] rounded-lg border border-elevation-overlay-border bg-elevation-overlay-surface p-[var(--reddb-spatial-inset-md)] text-elevation-overlay-foreground shadow-elevation-overlay",
      metricGroup: "flex flex-col gap-[var(--reddb-spatial-gap-sm)]",
      metricGroupTitle: "text-caption font-medium text-foreground",
      metricRow: "flex items-center justify-between gap-[var(--reddb-spatial-gap-md)]",
      metricMeta: "flex min-w-0 flex-col",
      metricLabel: "text-caption text-ink-muted",
      metricSub: "text-caption text-ink-muted",
      metricValueWrap: "inline-flex shrink-0 items-center gap-[var(--reddb-spatial-gap-sm)]",
      metricValue: "font-code text-caption numeric text-foreground",
      subItemRow: "flex w-full items-center justify-between gap-[var(--reddb-spatial-gap-md)] rounded-md px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-gap-sm)] text-left text-caption transition-[transform,scale] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] hover:bg-state-hover active:scale-[var(--reddb-motion-press-scale)] reddb-press-reach focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus",
      subItemMeta: "flex min-w-0 flex-col",
      subItemDesc: "truncate text-caption text-ink-muted",
    },
    variants: {
      side: {
        top: { panel: "bottom-full mb-[var(--reddb-spatial-gap-sm)]" },
        bottom: { panel: "top-full mt-[var(--reddb-spatial-gap-sm)]" },
      },
      flyoutSide: {
        end: {
          flyout: "start-full ms-[var(--reddb-spatial-gap-sm)] top-0",
          metricsFlyout: "start-full ms-[var(--reddb-spatial-gap-sm)] bottom-0",
        },
        start: {
          flyout: "end-full me-[var(--reddb-spatial-gap-sm)] top-0",
          metricsFlyout: "end-full me-[var(--reddb-spatial-gap-sm)] bottom-0",
        },
      },
      // The accent paints an aria-hidden glyph such as ✦, a mark rather than copy.
      accent: {
        primary: { iconSlot: "text-primary reddb-mark" },
        "series-1": { iconSlot: "text-series-1" },
        "series-2": { iconSlot: "text-series-2" },
        "series-3": { iconSlot: "text-series-3" },
        "series-4": { iconSlot: "text-series-4" },
        "series-5": { iconSlot: "text-series-5" },
        "series-6": { iconSlot: "text-series-6" },
        muted: { iconSlot: "text-ink-muted" },
      },
    },
    defaultVariants: {
      side: "bottom",
      flyoutSide: "end",
      accent: "series-1",
    },
  },
  typeRoleMerge,
);

export type ConfigPickerVariants = VariantProps<typeof configPicker>;
