import type { PricingFeature, PricingPlan, PricingStructuredData } from "../models/pricing";
/** Portable Pricing properties shared by native adapters. */
export interface PricingContract {
    /** Accessible name of the comparison table, rendered as its caption. */
    caption: string;
    /**
         * The plans compared, in column order: each has an `id`, a `name`, a caller-formatted `price`,
         * `values` keyed by feature, a conversion `action` and an optional `featured` emphasis.
         */
    plans: readonly PricingPlan[];
    /**
         * The feature rows, in order; each `key` reads that feature's value from every plan's `values`.
         */
    features: readonly PricingFeature[];
    /** Visible row heading for caller-formatted prices. */
    priceLabel?: string;
    /** Visible row heading for plan actions. */
    actionLabel?: string;
    /** Visible heading for the feature-name column. */
    detailsLabel?: string;
    /**
         * Opt in to emitting the plans as a schema.org `Product` with one `Offer` per plan that has an
         * `amount`. Defaults to off, so a page that already describes the product never
         * emits it twice.
         */
    structuredData?: PricingStructuredData;
}
