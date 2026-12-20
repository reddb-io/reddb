import { tv } from "./tv";
import { typeRoleMerge } from "./type-roles";
import type { Tone } from "./tone";
import type { BuiltinIconName } from "./core/icon";

/** The Base Icon each tone leads with when no `leading` visual is given: Callout's set, drawn at the caption glyph. */
export const snackbarMarks: Record<Tone, BuiltinIconName> = {
  neutral: "info", info: "info", success: "check", warning: "triangle-alert", danger: "circle-alert",
};

export const snackbar = tv({
  slots: {
    root: "inline-flex max-w-full items-center gap-[var(--reddb-spatial-gap-md)] rounded-full border border-elevation-base-border bg-elevation-raised-surface py-[var(--reddb-spatial-gap-md)] ps-[var(--reddb-spatial-inset-md)] pe-[var(--reddb-spatial-inset-sm)] text-caption text-foreground transition-[opacity,--reddb-snackbar-travel,visibility] motion-reduce:transition-none",
    mark: "inline-flex shrink-0 items-center",
    visual: "inline-flex size-[var(--reddb-spatial-control-height-sm)] shrink-0 items-center justify-center overflow-hidden rounded-full text-caption [&>img]:size-full [&>img]:object-cover",
    message: "min-w-0 wrap-break-word",
    action: "ms-[var(--reddb-spatial-inset-md)] shrink-0 rounded-full",
  },
  variants: {
    visible: {
      true: { root: "visible opacity-100 duration-normal ease-entrance starting:opacity-0 starting:[--reddb-snackbar-travel:calc(var(--reddb-spatial-control-height-md)+var(--reddb-spatial-inset-md))]" },
      false: { root: "invisible opacity-0 duration-fast ease-exit [--reddb-snackbar-travel:calc(var(--reddb-spatial-control-height-md)+var(--reddb-spatial-inset-md))]" },
    },
    motion: {
      "from-top": { root: "[translate:0_calc(-1*var(--reddb-snackbar-travel))]" },
      "from-bottom": { root: "[translate:0_var(--reddb-snackbar-travel)]" },
      "from-left": { root: "[translate:calc(-1*var(--reddb-snackbar-travel))_0]" },
      "from-right": { root: "[translate:var(--reddb-snackbar-travel)_0]" },
      fade: {},
    },
    position: {
      "top-start": {}, "top-center": {}, "top-end": {},
      "bottom-start": {}, "bottom-center": {}, "bottom-end": {},
    },
    presentation: { discreet: {}, tonal: {} },
    tone: {
      neutral: { mark: "text-ink-muted" }, info: { mark: "text-feedback-info-foreground" },
      success: { mark: "text-feedback-success-foreground" }, warning: { mark: "text-feedback-warning-foreground" },
      danger: { mark: "text-feedback-danger-foreground" },
    },
    eye: { true: { action: "size-[max(var(--reddb-spatial-control-height-md),var(--reddb-spatial-target-min))] p-0" } },
  },
  compoundVariants: [
    { position: ["top-start", "top-center", "top-end", "bottom-start", "bottom-center", "bottom-end"], class: { root: "fixed z-[var(--reddb-layer-toast)] w-fit max-w-[calc(100%_-_2*var(--reddb-spatial-inset-md))]" } },
    { position: ["top-start", "top-center", "top-end"], class: { root: "top-[max(env(safe-area-inset-top),var(--reddb-spatial-inset-md))]" } },
    { position: ["bottom-start", "bottom-center", "bottom-end"], class: { root: "bottom-[max(env(safe-area-inset-bottom),var(--reddb-spatial-inset-md))]" } },
    { position: ["top-start", "bottom-start"], class: { root: "start-[var(--reddb-spatial-inset-md)]" } },
    { position: ["top-center", "bottom-center"], class: { root: "inset-x-0 mx-auto" } },
    { position: ["top-end", "bottom-end"], class: { root: "end-[var(--reddb-spatial-inset-md)]" } },
    { presentation: "tonal", tone: "neutral", class: { root: "bg-muted" } },
    { presentation: "tonal", tone: "info", class: { root: "bg-feedback-info-surface border-feedback-info-border/50" } },
    { presentation: "tonal", tone: "success", class: { root: "bg-feedback-success-surface border-feedback-success-border/50" } },
    { presentation: "tonal", tone: "warning", class: { root: "bg-feedback-warning-surface border-feedback-warning-border/50" } },
    { presentation: "tonal", tone: "danger", class: { root: "bg-feedback-danger-surface border-feedback-danger-border/50" } },
  ],
  defaultVariants: { presentation: "discreet", tone: "neutral", visible: true },
}, typeRoleMerge);

/** Scheme-aware foreground and ground for a graphical primary action. */
export const snackbarPrimaryEye =
  "bg-icon-action text-icon-action-ink hover:bg-icon-action-active active:bg-icon-action-active";
