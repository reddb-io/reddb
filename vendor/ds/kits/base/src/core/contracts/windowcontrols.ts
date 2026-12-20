/** Shared canonical WindowControls properties. */
export interface WindowControlsContract {
  /** Whether the window fills the screen. The middle button then restores it. Defaults to `false`. */
  maximized?: boolean;
  /** Show the minimize button. Defaults to `true`. */
  minimizable?: boolean;
  /** Show the maximize and restore button. Defaults to `true`. */
  maximizable?: boolean;
  /** Accessible name of the group. Defaults to `Window`. */
  label?: string;
  /** Accessible name and tooltip of the minimize button. Defaults to `Minimize`. */
  minimizeLabel?: string;
  /** Accessible name and tooltip of the maximize button. Defaults to `Maximize`. */
  maximizeLabel?: string;
  /** Accessible name and tooltip of the button while the window is maximized. Defaults to `Restore`. */
  restoreLabel?: string;
  /** Accessible name and tooltip of the close button. Defaults to `Close`. */
  closeLabel?: string;
}

/** Which window button was pressed. */
export type WindowControlAction = "minimize" | "maximize" | "restore" | "close";

/** The buttons a window shows, left to right, with their glyph and accessible name. */
export function windowControlButtons(contract: WindowControlsContract): { action: WindowControlAction; icon: "window-minimize" | "window-maximize" | "window-restore" | "x"; label: string }[] {
  const { maximized = false, minimizable = true, maximizable = true } = contract;
  return [
    ...(minimizable ? [{ action: "minimize" as const, icon: "window-minimize" as const, label: contract.minimizeLabel ?? "Minimize" }] : []),
    ...(maximizable
      ? [maximized
        ? { action: "restore" as const, icon: "window-restore" as const, label: contract.restoreLabel ?? "Restore" }
        : { action: "maximize" as const, icon: "window-maximize" as const, label: contract.maximizeLabel ?? "Maximize" }]
      : []),
    { action: "close" as const, icon: "x" as const, label: contract.closeLabel ?? "Close" },
  ];
}
