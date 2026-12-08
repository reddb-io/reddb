import type { BuiltinIconName } from "../icon";
import type { ToasterPosition } from "../../toaster.variants";
import type { Tone } from "../../tone";
import type { ToastAction } from "../toast-queue";

export type SnackbarMotion = "auto" | "from-top" | "from-bottom" | "from-left" | "from-right" | "fade";

/** Auto follows the vertical anchor and fades an inline capsule. */
export function snackbarMotion(position: ToasterPosition | undefined, motion: SnackbarMotion = "auto") {
  if (motion !== "auto") return motion;
  if (!position) return "fade";
  return position.startsWith("top-") ? "from-top" : "from-bottom";
}

/** An optional action, named for both its visible label and its accessible name. */
export interface SnackbarAction extends ToastAction {
  /** Built-in glyph for a circular action. Supply actionVisual for custom content, or omit both to show the label. */
  icon?: BuiltinIconName;
  /** Visual priority, independent of the message tone. Defaults to secondary. */
  variant?: "primary" | "secondary";
}

export interface SnackbarContract {
  /** Short message announced politely, or assertively for danger. */
  message: string;
  /** Meaning of the message. Defaults to neutral. */
  tone?: Tone;
  /** Discreet colors the mark. Tonal also colors the surface and border. Defaults to discreet. */
  presentation?: "discreet" | "tonal";
  /** Anchor in the viewport or containing overlay. Omit for normal inline layout. */
  position?: ToasterPosition;
  /** Entrance and exit direction. Auto follows the anchor. Reduced motion shows the final state immediately. */
  motion?: SnackbarMotion;
  /** Whether the message and its action are available. Defaults to true. */
  visible?: boolean;
  /** Optional labelled action, invoked by pointer or keyboard. */
  action?: SnackbarAction;
}
