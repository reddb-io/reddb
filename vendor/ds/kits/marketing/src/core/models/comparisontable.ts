/** One feature row in a competitor comparison. */
export interface ComparisonTableFeature {
    key: string;
    label: string;
}
/** One competitor column and its caller-owned feature values. */
export interface ComparisonTableCompetitor {
    id: string;
    name: string;
    values: Readonly<Record<string, string>>;
}
