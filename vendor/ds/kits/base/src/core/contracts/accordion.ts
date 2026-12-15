import type { AccordionItem } from "../../accordion.variants";
import type { SectionHeadingLevel } from "../../section-heading.variants";

/** Canonical portable Accordion properties, shared by native adapters. */
export interface AccordionContract {
/** Accessible name for the collection of sections. */
    label: string;
/**
     * The sections, in order: each has a unique `value`, a visible `label` and an optional
     * `disabled` flag.
     */
    items: readonly AccordionItem[];
/** Expanded item values, bindable (ADR 0026). Single mode retains at most one value. */
    value?: string[];
/**
     * Lets several sections stay open at once. When omitted, opening a section closes the previous
     * one.
     */
    multiple?: boolean;
/**
     * Disables the whole Accordion so no section can be toggled; one section is disabled through
     * its own item.
     */
    disabled?: boolean;
/**
     * Outline depth of each section header (`1`–`6`), keeping the document heading hierarchy
     * unbroken when nested beneath a section heading. Defaults to `3`.
     */
    headingLevel?: SectionHeadingLevel;
/**
     * Keeps closed panels in the served HTML with `hidden="until-found"`, so search engines,
     * LLMs and browser find-in-page (`Ctrl+F`) can read and auto-reveal collapsed answers.
     */
    hiddenUntilFound?: boolean;
/** Extra classes merged onto every section's trigger Button. */
    triggerClass?: string;
/** Extra classes merged onto every section's content region. */
    contentClass?: string;
}
