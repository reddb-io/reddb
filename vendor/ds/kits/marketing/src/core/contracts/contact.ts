/** Portable Contact properties shared by native adapters. */
export interface ContactContract {
    /** Visible text of the submit button. */
    submitLabel: string;
    /** Form-level failure associated with the native form boundary. */
    error?: string;
    /**
         * Tracking attribute passed through to the submit button (not the form) for caller-owned
         * analytics.
         */
    "data-track"?: string;
    /**
         * Tracking location attribute passed through to the submit button for caller-owned analytics.
         */
    "data-track-location"?: string;
    /** Tracking label attribute passed through to the submit button for caller-owned analytics. */
    "data-track-label"?: string;
    /** Extra classes applied to every field wrapper (label, control, help and error). */
    fieldClass?: string;
    /** Extra classes, merged onto the actions row that holds the submit button. */
    actionsClass?: string;
}
