import type { SectionHeadingLevel } from "@reddb-io/design-system/base";
/** Portable Faq properties shared by native adapters. */
export interface FaqContract {
    /** Disclosure engine. Defaults to managed (canonical Accordion). Native uses uncontrolled HTML details/summary, works without JavaScript and keeps every answer in SSR HTML. Native rejects value, callbacks and disabled items; multiple and structuredData remain available. */
    interaction?: "managed" | "native";
    /** Visible heading of the section; it also names the accordion. */
    title: string;
    /** Muted supporting text under the heading; omitted, none is rendered. */
    description?: string;
    /** Heading level of the section title; defaults to `2`. */
    level?: SectionHeadingLevel;
    /** Open question values, bindable through the canonical Accordion contract. */
    value?: string[];
    /**
         * Whether several questions can be open at once; defaults to `false`, which keeps at most one
         * open.
         */
    multiple?: boolean;
    /**
         * Opt in to emitting the questions as a schema.org `FAQPage` JSON-LD block, from
         * each item's `answerText`. Defaults to `false`, so a page that already describes the FAQ in
         * its head never emits it twice.
         */
    structuredData?: boolean;
}
