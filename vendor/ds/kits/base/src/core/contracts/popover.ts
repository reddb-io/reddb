type Side = "top" | "right" | "bottom" | "left";
type Align = "start" | "center" | "end";
import type { ButtonSize, ButtonVariant } from "../../button.variants";

/** Canonical portable Popover properties, shared by native adapters. */
export interface PopoverContract {
/** Accessible name for the Button that opens the Popover. */
    triggerLabel: string;
/** Associates an external field label with the trigger. */
    triggerId?: string;
/** Keeps Tab inside the popup while open. Set false for page filters. */
    trapFocus?: boolean;
/** Accessible name for the opened non-modal dialog. */
    contentLabel: string;
/** Whether the Popover is open. Bindable for controlled consumers. */
    open?: boolean;
/** Disables the canonical trigger Button. */
    disabled?: boolean;
/** Button emphasis for the trigger. */
    variant?: ButtonVariant;
/** Trigger size. Inherits its group or defaults to md. */
    size?: ButtonSize;
/** Preferred side of the trigger; collision handling may flip it. */
    side?: Side;
/** Preferred alignment along the selected side. */
    align?: Align;
/** Distance from the trigger in pixels. Defaults to the region's `gap-md`, so it follows Density. */
    sideOffset?: number;
/** Safe distance from viewport collision edges in pixels. */
    collisionPadding?: number;
/** Extra classes merged onto the canonical trigger Button. */
    triggerClass?: string;
}
