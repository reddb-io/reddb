import type { ComparisonTableFeature, ComparisonTableCompetitor } from "../models/comparisontable";
/** Portable ComparisonTable properties shared by native adapters. */
export interface ComparisonTableContract {
    /** Required visible caption that names the table. */
    caption: string;
    /**
         * Competitors, one column each after the feature column; a feature missing from a competitor's
         * `values` renders an empty cell.
         */
    competitors: readonly ComparisonTableCompetitor[];
    /**
         * Feature rows in display order, labelled in the row header; each `key` selects the value in
         * every competitor's `values`.
         */
    features: readonly ComparisonTableFeature[];
    /** Visible heading for the feature-name column. */
    detailsLabel?: string;
}
