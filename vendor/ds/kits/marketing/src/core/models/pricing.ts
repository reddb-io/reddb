export interface PricingFeature {
    /** Stable key used to read this feature from every plan. */
    key: string;
    /** Visible row heading. */
    label: string;
}
export interface PricingPlan {
    /** Stable key used for the plan's table column. */
    id: string;
    /** Visible column heading. */
    name: string;
    /** Caller-formatted price. */
    price: string;
    /**
     * Machine-readable price in `structuredData.currency`, such as `0` or `29`, for the plan's
     * schema.org `Offer`; a plan without it is left out of the structured data.
     */
    amount?: number;
    /** Caller-owned feature values keyed by PricingFeature.key. */
    values: Readonly<Record<string, string>>;
    /**
     * The offer group's one emphasis: only a featured plan's action
     * is the primary action; every other plan's is secondary.
     */
    featured?: boolean;
    /** Caller-owned conversion destination and label. */
    action: {
        label: string;
        href: string;
        "data-track"?: string;
        "data-track-location"?: string;
        "data-track-label"?: string;
    };
}
/** The product the plans are offers of, for the Pricing JSON-LD. */
export interface PricingStructuredData {
    /** The product's name. */
    name: string;
    /** ISO 4217 currency of every plan's `amount`, such as `USD`. */
    currency: string;
    /** One-sentence product description. */
    description?: string;
    /** Absolute URL of the pricing page. */
    url?: string;
    /** Brand name of the product. */
    brand?: string;
    /** Absolute origin that resolves each plan's root-relative action `href`. */
    origin?: string;
    /** Billing period of a recurring price, such as `month`. */
    billingPeriod?: string;
}
