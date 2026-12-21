import type { JsonLdDocument, JsonLdNode } from "@reddb-io/design-system/base";
/** Portable JsonLd properties shared by native adapters. */
export interface JsonLdContract {
    /**
         * The structured data: one document (a node, or a `@graph`) or a list of nodes, which is
         * emitted as one `@graph`. Build it with the Marketing Structured Data builders.
         */
    data: JsonLdDocument | readonly JsonLdNode[];
    /**
         * Where the block goes: `head` (the default) inside `<svelte:head>`, or `inline` at the
         * component's position in the body, beside the content it describes.
         */
    placement?: "head" | "inline";
}
