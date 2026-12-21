export interface TechnicalListItem {
    id: string;
    title: string;
    meta?: string;
    code?: string;
    description?: string;
}
/** The ink the list is drawn in: page ink, or inverted for a dark band. */
export type TechnicalListInk = "default" | "inverted";
