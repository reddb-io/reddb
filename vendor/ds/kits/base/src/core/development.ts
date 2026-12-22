// Development-only diagnostics. They never change what renders.

/** Development detection works in Vite and native React build pipelines. */
export function inDevelopment(): boolean {
  return (import.meta as { env?: { DEV?: boolean } }).env?.DEV ??
    (globalThis as { process?: { env?: { NODE_ENV?: string } } }).process?.env?.NODE_ENV === "development";
}

const warned = new Set<string>();

/**
 * Warn, once per session and only in development, that `component` cannot do
 * what it was asked. `problem` says what is wrong, `fix` what to change.
 */
export function warnDevelopment(component: string, problem: string, fix: string): void {
  if (!inDevelopment()) return;
  const key = `${component}\u0000${problem}`;
  if (warned.has(key)) return;
  warned.add(key);
  console.warn(`[reddb ${component}] ${problem}. ${fix}`);
}

/** A test DOM loads no stylesheet, so nothing there says whether the application would. */
function drawsStyles(): boolean {
  return typeof getComputedStyle === "function" && !/jsdom|HappyDOM/i.test(globalThis.navigator?.userAgent ?? "");
}

/**
 * Warn in development when a mounted element is missing the styles it needs:
 * the DS stylesheet, or the Theme its region names. Without this the region
 * silently falls back to the Theme around it.
 */
export function checkStyles(component: string, element: Element | null | undefined): void {
  if (!inDevelopment() || !element || !drawsStyles()) return;
  const style = getComputedStyle(element);
  if (!style.getPropertyValue("--reddb-color-foreground").trim()) {
    warnDevelopment(
      component,
      "renders without the design system's stylesheet",
      "Import the design system's `styles.css` in the Tailwind entry CSS.",
    );
    return;
  }
  const theme = element.closest("[data-theme]")?.getAttribute("data-theme");
  const loaded = style.getPropertyValue("--reddb-theme-name").trim();
  // A stylesheet older than the marker names no Theme and cannot be judged, and
  // `light` and `dark` are another library's use of the attribute.
  if (theme && loaded && theme !== loaded && theme !== "light" && theme !== "dark") {
    warnDevelopment(
      component,
      `sits in data-theme="${theme}", but that Theme's stylesheet is not loaded, so it draws in "${loaded}"`,
      `Add "${theme}" to \`styles\` in design-system.manifest.json and Sync, or import theme-${theme}.css.`,
    );
  }
}

/**
 * Warn in development when highlighted code draws in one colour: Tailwind did
 * not generate the token utilities, so every span inherits the ink.
 */
export function checkCodeColors(component: string, code: Element | null | undefined): void {
  // Forced colours paint every token alike on purpose.
  if (!inDevelopment() || !code || !drawsStyles() || matchMedia("(forced-colors: active)").matches) return;
  const token = code.querySelector(
    '[data-code-token="keyword"], [data-token-kind="keyword"], [data-code-token="string"], [data-token-kind="string"]',
  );
  if (!token || token.tagName === "MARK" || getComputedStyle(token).color !== getComputedStyle(code).color) return;
  warnDevelopment(
    component,
    "highlights code, but its tokens draw in the plain text colour",
    "Tailwind is not scanning the design system: add an `@source` for the vendored package (vendor/ds) to the Tailwind entry CSS.",
  );
}
