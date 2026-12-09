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
}
