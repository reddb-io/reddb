// Disclosure's token-only appearance seam; Collapsible owns expanded state.
import { tv, type VariantProps } from "./tv";

export const disclosure = tv({
  slots: {
    root: "min-w-0 rounded-md border border-muted",
    // `group` is what the indicator's expanded-state rotation reads.
    trigger: "group w-full justify-between",
    // The chevron is a glyph beside the trigger's label, so it follows the
    // label role through Button's pairing (ADR 0054).
    indicator: "ml-auto inline-flex shrink-0 text-ink-muted transition-[transform,rotate] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] group-aria-expanded:rotate-180",
    content: "border-t border-muted p-[var(--reddb-spatial-inset-md)] text-foreground transition-[opacity,translate] duration-[var(--reddb-motion-slide-duration)] ease-[var(--reddb-easing-emphasized)] starting:opacity-0 starting:-translate-y-1",
  },
});

export type DisclosureVariants = VariantProps<typeof disclosure>;
