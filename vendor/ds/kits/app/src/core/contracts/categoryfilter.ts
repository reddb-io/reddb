import type { CategoryFilterOption } from "../../composites/category-filter.variants";

/** Portable CategoryFilter properties shared by native adapters. */
export interface CategoryFilterContract {
/** Visible name for the category choices. */
    legend: string;
    /** Give the choices a compact disclosure header. Closing keeps selections in the native form. */
    collapsible?: boolean;
    /** Use a compact uppercase heading, vertical grouping rule and aligned counts. */
    grouped?: boolean;
    /** Start a collapsible group closed. Defaults to expanded. */
    defaultCollapsed?: boolean;
/** Caller-owned categories rendered as native checkbox choices. */
    options: readonly CategoryFilterOption[];
/** Checked values (`bind:value`). Start filters empty to include all results. Match any checked value within a group and intersect active groups. */
    value?: string[];
/** Optional native form name shared by every category. */
    name?: string;
/** Disables the whole fieldset and every category checkbox. Defaults to `false`. */
    disabled?: boolean;
/**
     * Extra classes, merged over the list slot's own, onto the element that wraps the checkboxes.
     */
    listClass?: string;
/** Extra classes, merged over the option slot's own, onto each checkbox's field wrapper. */
    optionClass?: string;
}
