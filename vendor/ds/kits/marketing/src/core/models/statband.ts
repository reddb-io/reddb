/** One metric and its supporting marketing claim. */
export interface StatBandItem {
    id: string;
    metric: string;
    claim: string;
}
export type StatBandColumns = 2 | 3 | 4;
export type StatBandLayout = "band" | "grid";
