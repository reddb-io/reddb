import type { NewsletterSignupPlacement, NewsletterSignupStatus } from "../models/newslettersignup";
type HeadingLevel = 1 | 2 | 3 | 4 | 5 | 6;
/** Portable NewsletterSignup properties shared by native adapters. */
export interface NewsletterSignupContract {
    /** Visible label of the email field, which is also its accessible name. */
    label: string;
    /** Text of the submit button while `status` is `idle`. */
    submitLabel: string;
    /**
         * Where the submission stands, owned by the caller: `idle` (default), `submitting` (busy and
         * disabled), `error` (button reads `retryLabel`) or `success` (the form is replaced by a
         * success alert).
         */
    status?: NewsletterSignupStatus;
    /** Submit button text while `status` is `submitting`. Defaults to `Submitting…`. */
    submittingLabel?: string;
    /** Submit button text while `status` is `error`. Defaults to `Try again`. */
    retryLabel?: string;
    /** Success alert title when `status` is `success`. Defaults to `Subscription confirmed`. */
    successTitle?: string;
    /**
         * Body of the success alert shown when `status` is `success`; defaults to a short confirmation
         * sentence.
         */
    successDescription?: string;
    /** Page placement changes arrangement, never the form's submission behavior. */
    placement?: NewsletterSignupPlacement;
    /** Optional heading above the field, rendered at `level`; nothing renders when omitted. */
    headline?: string;
    /** Optional supporting copy under the headline, in muted ink. */
    description?: string;
    /** Heading level (`1` to `6`) of the `headline`; defaults to `2`. */
    level?: HeadingLevel;
    /** Form field name of the email input in the submitted data. Defaults to `email`. */
    name?: string;
    /**
         * Initial value of the email input; the input is not bound back, so read what was typed from
         * the submit event.
         */
    value?: string;
    /** Placeholder text of the email input; it never replaces the label. */
    placeholder?: string;
    /** Supporting text shown under the field and announced with the input as its description. */
    help?: string;
    /**
         * Validation message for the email field; it is shown under the field, marks the input invalid
         * and is announced with it.
         */
    error?: string;
    /** Marks the email field as required, visibly and natively. Defaults to `false`. */
    required?: boolean;
    /**
         * Disables the email input and the submit button; both are also disabled while `status` is
         * `submitting`.
         */
    disabled?: boolean;
    /** Bot-trap field name. The field is always absent from focus and accessibility output. */
    honeypotName?: string;
    /** Tracking attribute passed through to the submit button for caller-owned analytics. */
    "data-track"?: string;
    /**
         * Tracking location attribute passed through to the submit button for caller-owned analytics.
         */
    "data-track-location"?: string;
    /** Tracking label attribute passed through to the submit button for caller-owned analytics. */
    "data-track-label"?: string;
    /** Extra classes merged onto the email Field wrapper. */
    fieldClass?: string;
    /** Extra classes merged onto the email `Input`. */
    inputClass?: string;
    /** Extra classes merged onto the element that wraps the submit button. */
    actionsClass?: string;
}
