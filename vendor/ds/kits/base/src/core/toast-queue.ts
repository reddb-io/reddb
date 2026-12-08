// The transient-notification queue (ADR 0056): framework-independent, so the
// Svelte and React Toasters share one behaviour.
//
// - At most `max` toasts show at once; the rest wait in order and show as
//   shown ones leave.
// - A shown toast dismisses itself after its duration. A toast with an action
//   never does unless the caller sets a duration (WCAG 2.2.1: a person must be
//   able to reach the action), and `duration: null` keeps any toast until it
//   is dismissed.
// - Timers pause while the person is reading or acting (hover, focus, a
//   blurred window) and resume with the time that was left.
// - A push with an id already queued replaces that toast instead of stacking
//   a duplicate, and restarts its timer.

import type { Tone } from "../tone";

/** A follow-up the person can take from the toast. */
export interface ToastAction {
  /** Visible and accessible label of the action. */
  label: string;
  /** Called when the person takes the action; the toast is dismissed after it. */
  onaction: () => void;
}

/** What a caller pushes. */
export interface ToastInput {
  /** Stable identity; pushing it again replaces the queued toast. */
  id?: string;
  /** What the toast means; danger and warning are announced assertively. Defaults to `neutral`. */
  tone?: Tone;
  /** Required announcement text. */
  title: string;
  /** Optional detail under the title. */
  description?: string;
  /** Optional follow-up; a toast with one stays until handled unless `duration` is set. */
  action?: ToastAction;
  /** Milliseconds shown before it leaves on its own; `null` keeps it until dismissed. */
  duration?: number | null;
}

/** A queued toast, with its identity and duration resolved. */
export interface Toast {
  id: string;
  tone: Tone;
  title: string;
  description?: string;
  action?: ToastAction;
  duration: number | null;
}

export interface ToastQueueOptions {
  /** Toasts shown at once. Defaults to 3. */
  max?: number;
  /** Default milliseconds a toast without an action is shown. Defaults to 6000. */
  duration?: number;
  /** Timer seams, for tests and non-browser hosts. */
  schedule?: (callback: () => void, delay: number) => unknown;
  cancel?: (handle: unknown) => void;
  now?: () => number;
}

export interface ToastQueue {
  /** Queue a toast and return its id. */
  push(toast: ToastInput): string;
  /** Remove a toast, shown or waiting. */
  dismiss(id: string): void;
  /** Remove every toast. */
  clear(): void;
  /** Stop every running timer, keeping the time each had left. */
  pause(): void;
  /** Restart the paused timers with the time each had left. */
  resume(): void;
  /** The toasts shown now, oldest first. */
  snapshot(): readonly Toast[];
  /** Be told whenever the shown toasts change; returns the unsubscribe. */
  subscribe(listener: (shown: readonly Toast[]) => void): () => void;
}

/** Whether a toast's announcement should interrupt (`alert`) or wait (`status`). */
export function toastRole(tone: Tone): "alert" | "status" {
  return tone === "danger" || tone === "warning" ? "alert" : "status";
}

export function createToastQueue(options: ToastQueueOptions = {}): ToastQueue {
  const max = Math.max(1, options.max ?? 3);
  const fallback = options.duration ?? 6000;
  const schedule = options.schedule ?? ((callback, delay) => setTimeout(callback, delay));
  const cancel = options.cancel ?? ((handle) => clearTimeout(handle as ReturnType<typeof setTimeout>));
  const now = options.now ?? (() => Date.now());

  let toasts: Toast[] = [];
  let sequence = 0;
  let paused = false;
  const timers = new Map<string, { handle: unknown; deadline: number }>();
  const remaining = new Map<string, number>();
  const listeners = new Set<(shown: readonly Toast[]) => void>();

  // The shown toasts as one stable array between changes, so a framework
  // store (React's useSyncExternalStore) can compare snapshots by identity.
  let visible: readonly Toast[] = [];
  const shown = () => toasts.slice(0, max);
  const notify = () => {
    visible = shown();
    for (const listener of listeners) listener(visible);
  };

  function stop(id: string): void {
    const timer = timers.get(id);
    if (timer) cancel(timer.handle);
    timers.delete(id);
  }

  function start(toast: Toast, delay = toast.duration): void {
    stop(toast.id);
    if (delay === null || paused) {
      if (delay !== null) remaining.set(toast.id, delay);
      return;
    }
    remaining.delete(toast.id);
    const handle = schedule(() => queue.dismiss(toast.id), delay);
    timers.set(toast.id, { handle, deadline: now() + delay });
  }

  /** Start timers for shown toasts that do not have one. */
  function arm(): void {
    for (const toast of shown()) {
      if (!timers.has(toast.id)) start(toast, remaining.get(toast.id) ?? toast.duration);
    }
  }

  const queue: ToastQueue = {
    push(input) {
      const id = input.id ?? `toast-${++sequence}`;
      const toast: Toast = {
        id,
        tone: input.tone ?? "neutral",
        title: input.title,
        description: input.description,
        action: input.action,
        duration: input.duration !== undefined ? input.duration : input.action ? null : fallback,
      };
      const index = toasts.findIndex((candidate) => candidate.id === id);
      if (index >= 0) {
        toasts = toasts.map((candidate, at) => (at === index ? toast : candidate));
        stop(id);
        remaining.delete(id);
      } else {
        toasts = [...toasts, toast];
      }
      arm();
      notify();
      return id;
    },
    dismiss(id) {
      if (!toasts.some((toast) => toast.id === id)) return;
      stop(id);
      remaining.delete(id);
      toasts = toasts.filter((toast) => toast.id !== id);
      arm();
      notify();
    },
    clear() {
      for (const id of timers.keys()) stop(id);
      remaining.clear();
      toasts = [];
      notify();
    },
    pause() {
      if (paused) return;
      paused = true;
      const at = now();
      for (const [id, timer] of timers) {
        remaining.set(id, Math.max(0, timer.deadline - at));
        cancel(timer.handle);
      }
      timers.clear();
    },
    resume() {
      if (!paused) return;
      paused = false;
      arm();
    },
    snapshot: () => visible,
    subscribe(listener) {
      listeners.add(listener);
      listener(visible);
      return () => listeners.delete(listener);
    },
  };
  return queue;
}
