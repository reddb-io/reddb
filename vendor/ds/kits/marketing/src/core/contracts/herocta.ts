import type { MarketingSectionSize } from "../models/section-size";
import type { ButtonVariant } from "@reddb-io/design-system/base";
/** Portable HeroCta properties shared by native adapters. */
export interface HeroCtaContract {
    /** The action's destination. A hero CTA is always a link. */
    href: string;
    /** Base emphasis, defaulting to the hero's affirmative action. */
    variant?: ButtonVariant;
    /** Waiting state delegated to Base Button. */
    loading?: boolean;
    /** Disabled anchor semantics delegated to Base Button. */
    disabled?: boolean;
    /** Fill the page-owned action column when requested. */
    block?: boolean;
    /**
         * Size relative to Density, on the control heights: `xs` a small Button, `sm` medium, `md`
         * (default) large, `lg` extra large.
         */
    size?: MarketingSectionSize;
}
