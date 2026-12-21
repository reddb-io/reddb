export interface CategoryChipItem {
    /** Stable consumer-owned category identity. */
    id: string;
    label: string;
    href: string;
    count: number;
    active?: boolean;
}
