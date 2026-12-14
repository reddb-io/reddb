/** Portable Banner properties shared by native adapters. */
export interface BannerContract {
    /** Visible text that names the announcement region. */
    title: string;
    /** Whether the canonical keyboard dismissal control is rendered. */
    dismissible?: boolean;
    /** Accessible name for the dismissal control. */
    dismissLabel?: string;
}
