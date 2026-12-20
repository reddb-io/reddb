

/** Canonical portable Disclosure properties, shared by native adapters. */
export interface DisclosureContract {
/** Visible text of the trigger Button that toggles the region. */
    label: string;
/** Whether the region is expanded, bindable. Defaults to closed. */
    open?: boolean;
/** Disables the trigger, so the region cannot be toggled. */
    disabled?: boolean;
/**
 * How the region is drawn: `framed` (default), a bordered panel under a
 * control-height header, or the quiet `flush`, with no frame and no inset and a
 * row-height header whose title is an eyebrow. Unset inside an `AppearanceRegion` at Tiny in the Application Theme,
 * `flush`.
 */
    variant?: "framed" | "flush";
/** Extra classes merged onto the trigger Button. */
    triggerClass?: string;
/** Extra classes merged onto the expandable region. */
    contentClass?: string;
}
