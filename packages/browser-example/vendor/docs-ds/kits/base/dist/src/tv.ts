// Memoized drop-in wrapper around `tailwind-variants`'s `tv()`.
//
// `tailwind-variants` invokes `tailwind-merge` on every call (~10–15 µs/call in V8),
// even when called repeatedly with identical variant props and no dynamic overrides
// (e.g., dense DataTable cells, KPI cards, sidebar rows, badges, buttons).
//
// Caching resolved class strings (and lazily memoized slot resolvers) in bounded
// per-recipe Maps turns steady-state calls into O(1) lookups (~0.05–0.15 µs/call)
// while delegating every cache miss and non-primitive prop (arrays, responsive
// variant objects) straight to `tailwind-variants` for 100% identical output.

import { tv as baseTv, type VariantProps } from "tailwind-variants";

export type { VariantProps };

const MAX_RECIPE_ENTRIES = 256;
const MAX_SLOT_ENTRIES = 64;
const UNCACHEABLE = "\0";

function propsKey(props: Record<string, unknown> | undefined): string {
  if (props === undefined) return "";
  let key = "";
  for (const k in props) {
    const v = props[k];
    if (v === undefined) continue;
    const t = typeof v;
    if (t === "string" || t === "number" || t === "boolean") {
      key += `${k}=${v}\x1f`;
    } else if (v === null) {
      key += `${k}=null\x1f`;
    } else {
      return UNCACHEABLE;
    }
  }
  return key;
}

function wrapSlotFn(
  slotFn: (slotProps?: Record<string, unknown>) => string,
): (slotProps?: Record<string, unknown>) => string {
  let noArg: string | undefined;
  let argCache: Map<string, string> | undefined;

  return (slotProps?: Record<string, unknown>): string => {
    if (slotProps === undefined) {
      if (noArg === undefined) noArg = slotFn();
      return noArg;
    }
    const key = propsKey(slotProps);
    if (key === UNCACHEABLE) return slotFn(slotProps);
    if (key === "") {
      if (noArg === undefined) noArg = slotFn(slotProps);
      return noArg;
    }
    if (argCache === undefined) argCache = new Map();
    let hit = argCache.get(key);
    if (hit === undefined) {
      hit = slotFn(slotProps);
      if (argCache.size >= MAX_SLOT_ENTRIES) {
        const oldest = argCache.keys().next().value;
        if (oldest !== undefined) argCache.delete(oldest);
      }
      argCache.set(key, hit);
    }
    return hit;
  };
}

function wrapSlots(
  rawSlots: Record<string, (slotProps?: Record<string, unknown>) => string>,
): Record<string, (slotProps?: Record<string, unknown>) => string> {
  const wrapped: Record<string, (slotProps?: Record<string, unknown>) => string> = {};
  for (const name in rawSlots) {
    const fn = rawSlots[name];
    if (typeof fn === "function") wrapped[name] = wrapSlotFn(fn);
  }
  return wrapped;
}

export const tv: typeof baseTv = ((options: unknown, config?: unknown) => {
  const raw = (baseTv as unknown as (o: unknown, c?: unknown) => Record<string, unknown> & ((props?: Record<string, unknown>) => unknown))(
    options,
    config,
  );
  const isSlotted = Boolean(raw.slots);
  let noArgHit: unknown;
  let hasNoArg = false;
  const cache = new Map<string, unknown>();

  const resolve = (props?: Record<string, unknown>): unknown => {
    const value = raw(props);
    return isSlotted && typeof value === "object" && value !== null
      ? wrapSlots(value as Record<string, (slotProps?: Record<string, unknown>) => string>)
      : value;
  };

  const cached = (props?: Record<string, unknown>): unknown => {
    if (props === undefined) {
      if (!hasNoArg) {
        noArgHit = resolve(undefined);
        hasNoArg = true;
      }
      return noArgHit;
    }
    const key = propsKey(props);
    if (key === UNCACHEABLE) return resolve(props);
    if (key === "") {
      if (!hasNoArg) {
        noArgHit = resolve(props);
        hasNoArg = true;
      }
      return noArgHit;
    }
    let hit = cache.get(key);
    if (hit === undefined) {
      hit = resolve(props);
      if (cache.size >= MAX_RECIPE_ENTRIES) {
        const oldest = cache.keys().next().value;
        if (oldest !== undefined) cache.delete(oldest);
      }
      cache.set(key, hit);
    }
    return hit;
  };

  return Object.assign(cached, raw);
}) as unknown as typeof baseTv;
