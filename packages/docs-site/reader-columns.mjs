import { parseFragment, serializeOuter } from 'parse5'

// Keep an example with the prose that introduces it. The DOM stays in reading
// order when the two tracks collapse, including without JavaScript.
export function readerColumns(article) {
  const pairs = []
  let prose = [], examples = []
  function finish() {
    if (!prose.length && !examples.length) return
    const companion = examples.length ? '<div class="reader-examples">' + examples.join('\n') + '</div>' : ''
    pairs.push('<div class="reader-pair"><div class="reader-prose">' + prose.join('\n') + '</div>' + companion + '</div>')
    prose = []
    examples = []
  }
  for (const node of parseFragment(article).childNodes) {
    if (node.nodeName === '#text' && !node.value.trim()) continue
    const companion = ['figure', 'pre', 'aside', 'form', 'details'].includes(node.tagName)
      || node.attrs?.some(attr => attr.name === 'data-native-values' || (attr.name === 'class' && attr.value === 'companion'))
    if (!companion && (examples.length || /^h[1-6]$/.test(node.tagName))) finish()
    const target = companion ? examples : prose
    target.push(serializeOuter(node))
  }
  finish()
  return pairs.join('\n')
}
