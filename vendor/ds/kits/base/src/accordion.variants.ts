// Accordion's public item contract and token-only appearance seam.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export interface AccordionItem {
  value: string;
  label: string;
  disabled?: boolean;
}

export const accordion = tv({
  slots: {
    root: "min-w-0 divide-y divide-muted border-y border-muted",
    item: "min-w-0",
    header: "m-0",
    // `group` is what the indicator's expanded-state rotation reads.
    trigger: [
      "group min-h-[var(--reddb-spatial-control-height-sm)] w-full justify-between rounded-none px-0 text-left",
      "data-[state=open]:text-foreground",
    ].join(" "),
    label: "min-w-0 [white-space:var(--reddb-composition-accordion-label-ws,nowrap)] [overflow:var(--reddb-composition-accordion-label-ov,hidden)] [text-overflow:var(--reddb-composition-accordion-label-to,ellipsis)] [font-size:var(--reddb-composition-accordion-label-size,inherit)] [line-height:var(--reddb-composition-accordion-label-lh,inherit)]",
    // The chevron is a glyph beside the trigger's label, so it follows the
    // label role through Button's pairing (ADR 0054).
    indicator: "ml-auto inline-flex shrink-0 text-ink-muted transition-[transform,rotate] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] group-aria-expanded:rotate-180",
    content: "overflow-hidden pb-[var(--reddb-spatial-inset-md)] text-foreground transition-[opacity,translate] duration-[var(--reddb-motion-slide-duration)] ease-[var(--reddb-easing-emphasized)] starting:opacity-0 starting:-translate-y-1",
  },
}, typeRoleMerge);

export type AccordionVariants = VariantProps<typeof accordion>;
