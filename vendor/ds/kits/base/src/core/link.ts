/**
 * Ensures `target="_blank"` anchors always include `noopener` and `noreferrer`,
 * merging with any caller-supplied `rel` tokens (`nofollow`, `sponsored`, `ugc`,
 * `external`, `prev`, `next`, `tag`, `author`, …) without duplicating tokens.
 */
export function safeRel(
  target: string | null | undefined,
  rel: string | null | undefined,
): string | undefined {
  const existing = (rel ?? "").trim().split(/\s+/).filter(Boolean);
  if (target !== "_blank") return existing.length > 0 ? existing.join(" ") : undefined;
  const seen = new Set(existing.map((token) => token.toLowerCase()));
  const next = [...existing];
  for (const required of ["noopener", "noreferrer"]) {
    if (!seen.has(required)) {
      seen.add(required);
      next.push(required);
    }
  }
  return next.join(" ");
}
