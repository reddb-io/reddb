import type { GridListColumn, JsonLdNode, SectionHeadingLevel } from "@reddb-io/design-system/base";
import type { TeamMember } from "../models/team";
/** Opt-in schema.org `ItemList` of `Person` metadata for {@link TeamContract.structuredData}. */
export interface TeamStructuredData {
    /** Absolute origin (`https://example.com`) resolving root-relative member `href` and avatar URLs. */
    origin?: string;
    /** Optional organization node or its `@id`, emitted as each person's `worksFor`. */
    organization?: JsonLdNode | string;
}
/** Portable Team properties shared by native adapters. */
export interface TeamContract {
    /** Section heading, which also names the team section. */
    title: string;
    /** Optional supporting copy under the title. */
    description?: string;
    /** Heading level (`1` to `6`) of the title; defaults to `2`. */
    level?: SectionHeadingLevel;
    /**
         * People to show, in order: each has an `id`, `name`, `role`, an optional `bio`, an optional
         * `href` that links the name, an optional `avatarSrc` and a required `avatarFallback`.
         */
    members: readonly TeamMember[];
    /**
         * Maximum columns of the member grid, `1` to `4`; it steps down on narrow containers. Defaults
         * to `3`.
         */
    columns?: GridListColumn;
    /** Opt in to emitting an `ItemList` of `Person` JSON-LD block inline. Defaults to off. */
    structuredData?: boolean | TeamStructuredData;
}
