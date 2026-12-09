import { sqlGrammar } from './sql-grammar'

// Color the native inspector's text without replacing nodes owned by Svelte.
export function colorQueries(inspector: HTMLElement) {
  if (!globalThis.Highlight || !CSS.highlights) return
  const colors = new Map<string, Highlight>()
  function paint() {
    for (const highlight of colors.values()) highlight.clear()
    const fields = inspector.querySelectorAll('[aria-label="Request list"] button span:has(> span:not([title]) + span[title]) > span, [data-developer-request-summary] [title], [aria-label="Request details"] pre')
    for (const field of fields) {
      const text = field.firstChild
      if (!(text instanceof Text)) continue
      for (const token of sqlGrammar.tokenize(text.data)) {
        if (token.kind === 'text') continue
        let highlight = colors.get(token.kind)
        if (!highlight) {
          highlight = new Highlight()
          colors.set(token.kind, highlight)
          CSS.highlights.set('docs-sql-' + token.kind, highlight)
        }
        const range = new Range()
        range.setStart(text, token.start)
        range.setEnd(text, token.end)
        highlight.add(range)
      }
    }
  }
  paint()
  const observer = new MutationObserver(paint)
  observer.observe(inspector, { subtree: true, childList: true, characterData: true })
  return { destroy() {
    observer.disconnect()
    for (const kind of colors.keys()) CSS.highlights.delete('docs-sql-' + kind)
  } }
}
