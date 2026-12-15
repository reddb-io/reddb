/** A collapsible settings group with a count and actions scoped to its content. */
export interface SettingsSectionContract {
  /** Visible section heading. */
  title: string;
  /** Optional item count, including zero. */
  count?: number;
  /** Controlled disclosure state. Defaults to expanded. */
  open?: boolean;
}
