import * as pagefind from 'pagefind'
import { writeFile } from 'node:fs/promises'
import { decodeHTML } from 'entities'
import { resolve } from 'node:path'

// Only articles supplied by the public documentation catalog enter this index.
export async function writeSearchIndex(pages, output) {
  const { index, errors } = await pagefind.createIndex({
    rootSelector: 'article', forceLanguage: 'en', writePlayground: false,
    excludeSelectors: ['.reference-list', '.example-actions'],
  })
  const catalog = []
  try {
    if (errors.length) throw new Error(errors.join('\n'))
    for (const { path, title, article } of pages) {
      // Each rendered heading is a search destination, including headings inside a reference.
      // The renderer escapes code examples, so literal HTML in a sample stays plain text.
      const headings = [...article.matchAll(/<h([1-6])\b([^>]*)>([\s\S]*?)<\/h\1>/gi)]
      for (const [i, heading] of headings.entries()) {
        const [, level, attributes, label] = heading
        const id = /\bid="([^"]+)"/.exec(attributes)?.[1]
        if (!id && level !== '1') throw new Error('Missing search anchor in ' + path + ': ' + label)
        const body = article.slice(heading.index + heading[0].length, headings[i + 1]?.index)
        const name = level === '1' ? label : label + ' · ' + title
        const destination = path + '/' + (id ? '#' + id : '')
        catalog.push({ id: destination, label: decodeHTML(name.replace(/<[^>]+>/g, '')) })
        const { errors } = await index.addHTMLFile({
          url: '/' + destination,
          content: '<html lang="en"><body><article><h1>' + name + '</h1>' + body + '</article></body></html>',
        })
        if (errors.length) throw new Error(errors.join('\n'))
      }
    }
    const written = await index.writeFiles({ outputPath: resolve(output, 'pagefind') })
    if (written.errors.length) throw new Error(written.errors.join('\n'))
    await writeFile(resolve(output, 'search-headings.json'), JSON.stringify(catalog))
  } finally {
    await pagefind.close()
  }
}
