/** A searchable settings surface with independent sections and controls for expanding or collapsing the visible groups. */
export interface SettingsOverviewContract {
  /** Name of the settings scroll region. */
  label: string;
  /** Stable keys of the currently visible sections. */
  sections: readonly string[];
  /** Keys of the closed sections, including those currently filtered out. */
  collapsed?: readonly string[];
  /** Localized label for opening all matching sections. */
  expandLabel?: string;
  /** Localized label for closing all matching sections. */
  collapseLabel?: string;
}
