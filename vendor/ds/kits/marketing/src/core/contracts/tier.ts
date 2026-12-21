import type { SectionHeadingLevel } from "@reddb-io/design-system/base";
/** Portable Tier properties shared by native adapters. */
export interface TierContract {
    /** Short caption above the tier name, such as who the tier is for. */
    eyebrow: string;
    /** The tier's name, rendered as its heading at `level`. */
    name: string;
    /** Caller-formatted price text shown under the name. */
    price: string;
    /** What the tier includes, one string per bullet of the feature list. */
    features: readonly string[];
    /** Small print under the action, such as billing terms. */
    footnote: string;
    /**
         * The offer group's one emphasis: the featured tier wears the
         * accent edge and the primary action; every other tier's action is secondary.
         */
    featured?: boolean;
    /** Heading level (`1` to `6`) of the tier name; defaults to `3`. */
    level?: SectionHeadingLevel;
}
