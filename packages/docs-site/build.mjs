import { createHash } from 'node:crypto'
import { cp, mkdir, readdir, readFile, writeFile } from 'node:fs/promises'
import { dirname, relative, resolve, sep } from 'node:path'
import { fileURLToPath } from 'node:url'
import { renderDocsHero } from '../browser-example/scripts/render-docs-hero.mjs'
import { designSystemAssets } from './design-system-assets.mjs'
import { readerColumns } from './reader-columns.mjs'
import { Marked } from 'marked'
import { decodeHTML } from 'entities'
import { writeSearchIndex } from './search.mjs'
import { buildHybridSearch } from './search/build.mjs'
import { typeGuides } from './type-guides.mjs'
import { typeNames } from './type-names.mjs'
import { functionGroups } from './functions.mjs'
import { sections, collectionGroups, typeGroups, families, examples, exampleFor, graphActions } from './catalog.mjs'

const repo = fileURLToPath(new URL('../../', import.meta.url))
const docs = resolve(repo, 'docs')
const output = resolve(process.argv[2] ?? resolve(repo, 'dist/docs'))
const { version: browserVersion } = JSON.parse(await readFile(resolve(repo, 'packages/browser/package.json'), 'utf8'))
// A manual docs rebuild can run ahead of the published server.
const serverVersion = process.env.REDDB_SERVER_VERSION || browserVersion
if (!/^\d+\.\d+\.\d+$/.test(serverVersion)) throw new Error('Invalid RedDB server version')
const archive = 'https://github.com/reddb-io/reddb/blob/f1106b7a210585016b21074b297acd1ff86eea21/docs/legacy/'
const layout = await readFile(resolve(docs, 'layout.html'), 'utf8')
const reader = await readFile(resolve(docs, 'reader.html'), 'utf8')
const signup = 'https://app.reddb.io/register?source=docs'
const collectionPages = Object.entries(collectionGroups).flatMap(([group, items]) =>
  items.map(({ slug, ...item }) => ({
    ...item, section: 'collections', group,
    file: slug === 'queues' ? slug : 'collections/' + slug,
    path: slug === 'queues' ? 'guide/queues' : 'guide/collection-models/' + slug,
  })))
const docsOrigin = 'https://docs.reddb.io/'
const canonical = page => new URL(page.path ? page.path + '/' : '', docsOrigin).href
const pages = [
  { path: '', file: 'home', title: 'RedDB Documentation', summary: 'Learn RedDB with interactive SQL examples.' },
  { path: 'reference', file: 'reference', section: 'queries', title: 'Queries', summary: 'Look up RedDB contracts, types and algorithms.' },
  { path: 'reference/functions', file: 'functions', section: 'queries', title: 'SQL functions', summary: 'Look up text, number, date, JSON, map and aggregate functions with their results.' },
  { path: 'reference/transactions', file: 'transactions', section: 'queries', title: 'Transactions', summary: 'Open a table transaction, read pending writes and finish with COMMIT or ROLLBACK.' },
  { path: 'reference/directed-path-edges', file: 'directed-path-edges', section: 'queries', title: 'directed_path_edges', summary: 'Arguments, edge rows and path selection in directed_path_edges.' },
  { path: 'lab', file: 'lab', section: 'lab', title: 'Lab', summary: 'Run graph and fare experiments in your browser.' },
  { path: 'lab/rest', file: 'rest-lab', section: 'lab', title: 'Local REST API', summary: 'Publish a table in this tab and query it with fetch, even offline.' },
  { path: 'lab/route-selection', file: 'route-selection', section: 'lab', title: 'Explore route selection', summary: 'Predict a directed path and test it in a private browser graph.' },
  { path: 'guide/getting-started', file: 'getting-started', section: 'introduction', title: 'Getting started', summary: 'Understand collections, choose a deployment and connect to RedDB.' },
  { path: 'guide/collection-models', file: 'collection-models', section: 'collections', title: 'Collection models', summary: 'Choose among eight collection models for records, logs, API metrics, graphs, spatial search and jobs.' },
  ...collectionPages,
  { path: 'guide/drivers', file: 'drivers', section: 'drivers', title: 'Language drivers', summary: 'Find your language binding and check its deployment coverage.' },
  { path: 'guide/postgresql', file: 'postgresql', section: 'drivers', title: 'PostgreSQL connections', summary: 'Connect with postgres://, psql and pgx. Configure verified TLS and SCRAM.' },
  { path: 'guide/embedded', file: 'deploy-embedded', section: 'deployment', title: 'Embedded', summary: 'Open RedDB in memory or in a persistent file inside your application.' },
  { path: 'guide/nano-esp32', file: 'nano-esp32', section: 'deployment', title: 'Arduino Nano ESP32', summary: 'Install the experimental RedDB recovery firmware over USB with Web Serial.' },
  { path: 'guide/server', file: 'deploy-server', section: 'deployment', title: 'Server and read replicas', summary: 'Start a container, mount a volume and configure a primary and read replica.' },
  { path: 'guide/cluster', file: 'deploy-cluster', section: 'deployment', title: 'Cluster', summary: 'Configure cluster members and understand range ownership.' },
  { path: 'guide/serverless', file: 'deploy-serverless', section: 'deployment', title: 'Serverless', summary: 'Understand cold start, remote storage and writer leases.' },
  { path: 'engine', file: 'engine', section: 'engine', title: 'Engine', summary: 'Follow path selection, vector lookup and storage recovery.' },
  { path: 'deployment', file: 'deployment', section: 'deployment', title: 'Deployment', summary: 'Choose where to run RedDB and how it persists your data.' },
  { path: 'types', file: 'types', section: 'types', title: 'Column types', summary: 'Look up column types, their accepted values and their SQL declarations.' },
  { path: 'types/flight-fares', file: 'flight-fares', section: 'lab', title: 'Flight fare lab', summary: 'Explore fare history, a moving average, a local API and cache hits.' },
  { path: 'algorithms', file: 'algorithms', section: 'engine', title: 'Algorithms', summary: 'Explore graph algorithms and vector search in RedDB.' },
]
const escape = value => value.replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;').replaceAll('"', '&quot;')
const icon = path => `<svg width="21" height="21" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${path}"/></svg>`
const referencePaths = new Map([['/query/scalar-functions.md', 'reference/functions']])
for (const [family, slugs] of Object.entries(families)) {
  for (const slug of slugs) {
    const source = await readFile(resolve(docs, 'legacy', family, slug + '.md'), 'utf8')
    const [, title, body] = /^# ([^\r\n]+)\r?\n+([\s\S]*)$/.exec(source)
    const path = (family === 'types' ? 'types/' : 'algorithms/' + family + '/') + slug
    referencePaths.set('/' + family + '/' + slug + '.md', path)
    pages.push({ path, section: family === 'types' ? 'types' : 'engine', title, summary: family === 'types' ? typeGuides[slug].task : title + ' reference for RedDB.', family, slug, body })
  }
}

function headingId(text) {
  return text.toLowerCase().replace(/[^\p{L}\p{N} -]/gu, '').trim().replace(/\s+/g, '-')
}

const typePages = new Map(pages.filter(page => page.family === 'types').map(page => [page.slug, page]))

function typeIndex(href) {
  const groups = Object.entries(typeGroups).map(([label, slugs]) => {
    const rows = slugs.map(slug => {
      const { title, path, body } = typePages.get(slug)
      const types = [...body.matchAll(/^## ([A-Z]\w*(?: \/ \w+)?)\r?$/gm)]
        .map(([, name]) => name)
        .filter(name => slug !== 'primitives' || !['Secret', 'Password'].includes(name))
        .map(name => '<a href="' + href(path) + '#' + headingId(name) + '">' + escape(name) + '</a>')
      return '<li><a href="' + href(path) + '"><strong>' + escape(title) + '</strong></a>'
        + '<p>' + escape(typeGuides[slug].task) + '</p>' + types.join(' \u00b7 ') + '</li>'
    })
    return '<section><h3 id="' + headingId(label) + '">' + label + '</h3><ul>' + rows.join('') + '</ul></section>'
  })
  return '<div class="type-index">' + groups.join('') + '</div>'
}

function typeNameTable(href) {
  const links = new Map([...typePages.values()].flatMap(({ path, body }) =>
    [...body.matchAll(/^## ([A-Z]\w*)\r?$/gm)].map(([, name]) => [name, href(path) + '#' + headingId(name)])))
  const rows = Object.entries(typeNames).map(([name, others]) => {
    if (!links.has(name)) throw new Error('Unknown column type: ' + name)
    return '<tr><td>' + others.map(other => '<code>' + other + '</code>').join(', ') + '</td><td><a href="' + links.get(name) + '">' + name + '</a></td></tr>'
  })
  return '<div class="table-scroll"><table><thead><tr><th scope="col">If you write</th><th scope="col">RedDB uses</th></tr></thead><tbody>'
    + rows.join('') + '</tbody></table></div>'
}

function functionReference() {
  return functionGroups.map(({ id, title, intro, run, sql, functions }) => {
    const rows = functions.map(([call, text, result, names = []]) => '<tr><td><code>' + escape(call) + '</code>'
      + (result === undefined ? '' : '<br>→ <code>' + escape(result) + '</code>') + '</td><td>' + text
      + (names.length ? ' Also named ' + names.map(name => '<code>' + name + '</code>').join(' and ') + '.' : '') + '</td></tr>')
    return '<h2 id="' + id + '">' + title + '</h2>' + intro
      + (run ? example('fn-' + id, run) : '<pre><code class="language-sql">' + escape(sql) + '</code></pre>')
      + '<div class="table-scroll function-table"><table><thead><tr><th scope="col">Call → result</th><th scope="col">What it does</th></tr></thead><tbody>'
      + rows.join('') + '</tbody></table></div>'
  }).join('')
}

const routeById = new Map(pages.map(page => [page.file ?? page.path, page.path]))
function pagePath(id) {
  if (!routeById.has(id)) throw new Error('Unknown documentation page: ' + id)
  return routeById.get(id)
}

function example(id, [name, sql, trips] = examples[id]) {
  const action = Object.hasOwn(graphActions, id) ? ` data-graph="${graphActions[id]}"` : ''
  const native = id === 'coordinates' ? 'Load airport map' : id === 'fareHistory' ? 'Load daily quotes' : ''
  const buttons = trips ? trips.map(([label, from, to]) =>
    `<button class="${controls.primary}" data-run data-from="${escape(from)}" data-to="${escape(to)}" disabled>▷ &nbsp; ${escape(label)}</button>`).join('')
    : '<button class="' + controls.primary + '" data-run disabled>▷ &nbsp; ' + (native ? 'Run in drawer' : 'Run example') + '</button>'
  return `<figure class="example" data-example="${id}"${action}><figcaption><span>${escape(name)}</span><small>SQL</small></figcaption><pre><code class="language-sql">${escape(sql)}</code></pre><div class="example-actions">${id === 'distance' ? '' : '<span>RedDB · WebAssembly</span>'}${native ? '<button class="' + controls.button + '" data-native-load disabled>' + native + '</button>' : ''}${buttons}</div></figure>`
    + (native ? `<div data-native-values="${id}"></div>` : '')
}

const footerNotices = `<button type="button" data-cookie-settings hidden>Cookie settings</button>
  <small class="recaptcha-disclosure">This site is protected by reCAPTCHA and the Google
    <a href="https://policies.google.com/privacy">Privacy Policy</a> and
    <a href="https://policies.google.com/terms">Terms of Service</a> apply.</small>`
const searchPages = []
const hybrid = process.env.REDDB_DOCS_SEARCH !== 'pagefind'
const docsearch = [process.env.DOCSEARCH_APP_ID, process.env.DOCSEARCH_SEARCH_KEY, process.env.DOCSEARCH_INDEX]
if (docsearch.some(Boolean) && !docsearch.every(Boolean)) throw new Error('Set DOCSEARCH_APP_ID, DOCSEARCH_SEARCH_KEY and DOCSEARCH_INDEX together.')
const searchConfig = docsearch.every(Boolean)
  ? `data-app-id="${escape(docsearch[0])}" data-search-key="${escape(docsearch[1])}" data-index="${escape(docsearch[2])}"` : hybrid ? 'data-hybrid' : ''

const hero = await renderDocsHero({ getStarted: './' + pagePath('getting-started') + '/', signup })
const { editorial, sidebarHeading, controls } = hero
const attributes = frame => Object.entries(frame).map(([name, value]) => `${name}="${escape(value)}"`).join(' ')
const railFrame = attributes(hero.railFrame)
const panelFrame = attributes(hero.panelFrame)
const navGroup = (title, links) => '<div class="nav-group"><h3 class="' + sidebarHeading + '">' + escape(title) + '</h3>' + links + '</div>'
const alertTones = { NOTE: 'neutral', TIP: 'success', IMPORTANT: 'info', WARNING: 'warning', CAUTION: 'danger' }

for (const page of pages) {
  const sectionPath = page.path.split('/')[0]
  const section = sections.find(item => item.id === page.section)
  const root = page.path ? '../'.repeat(page.path.split('/').length) : './'
  const href = path => root + (path ? path + '/' : '')
  const link = item => `<a href="${href(item.path)}"${item.path === page.path ? ' aria-current="page"' : ''}>${escape(item.title)}</a>`
  const list = family => pages.filter(item => item.family === family).map(link).join('')
  const peers = pages.filter(item => item.file && item.section === page.section && item.path)
  let nav = section ? navGroup(section.label, peers.filter(item => !item.group).map(link).join('')) : ''
  if (page.section === 'collections') {
    for (const group of Object.keys(collectionGroups)) {
      nav += navGroup(group, collectionPages.filter(item => item.group === group).map(link).join(''))
    }
  } else if (page.section === 'types') {
    for (const [label, slugs] of Object.entries(typeGroups)) {
      nav += navGroup(label, slugs.map(slug => link(typePages.get(slug))).join(''))
    }
  } else if (page.section === 'engine') {
    for (const [family, title] of Object.entries({ graph: 'Graph', vectors: 'Vectors' })) {
      nav += navGroup(title, list(family))
    }
  }
  let article
  if (page.file) {
    article = (await readFile(resolve(docs, 'pages', page.file + '.html'), 'utf8'))
      .replace('{{functions}}', functionReference)
      .replace(/{{control:(\w+)}}/g, (_, role) => controls[role])
      .replaceAll('{{serverVersion}}', serverVersion)
      .replace(/{{page:([\w/-]+)}}/g, (_, id) => href(pagePath(id)))
      .replace('{{footerNotices}}', footerNotices)
      .replace('{{typeIndex}}', () => typeIndex(href))
      .replace('{{typeNames}}', () => typeNameTable(href))
      .replace(/<aside data-note="(\w+)" title="([^"]+)">([\s\S]*?)<\/aside>/g,
        (_, tone, title, html) => editorial({ kind: 'callout', tone, title, html }))
      .replace(/<strong data-emphasis="(underline|danger)">(.*?)<\/strong>/g, (_, style, html) =>
        editorial({ kind: 'highlight', html, ...(style === 'danger' ? { variant: 'strong', tone: 'danger' } : {}) }))
      .replace(/<blockquote cite="([^"]+)" data-source="([^"]+)">([\s\S]*?)<\/blockquote>/g,
        (_, cite, title, html) => editorial({ kind: 'quote', cite, title, html }))
      .replace(/{{example:(\w+)}}/g, (_, id) => example(id))
      .replace(/{{list:(\w+)}}/g, (_, f) => '<div class="reference-list">' + list(f) + '</div>')
    if (page.file === 'home') {
      article = article.replace('{{landing}}', () => hero.landing(sections.map(item => ({ ...item, href: href(pagePath(item.entry)) }))))
      await mkdir(output, { recursive: true })
      await writeFile(resolve(output, 'hero.css'), hero.css)
      await writeFile(resolve(output, 'appearance.css'), hero.appearance)
    }
    if (page.file === 'drivers') {
      const { drivers } = JSON.parse(await readFile(resolve(docs, 'legacy/conformance/deployment-mode-matrix.json'), 'utf8'))
      const rows = drivers.map(({ language, facade, package_roots, modes }) => {
        const cells = ['embedded', 'server_replica', 'cluster', 'serverless'].map(mode => {
          const { status } = modes[mode]
          return '<td>' + escape(status[0].toUpperCase() + status.slice(1)) + '</td>'
        })
        return '<tr><th scope="row">' + escape(language) + '</th><td><a href="https://github.com/reddb-io/reddb/tree/main/'
          + escape(package_roots[0]) + '"><code>' + escape(facade) + '</code></a></td>' + cells.join('') + '</tr>'
      })
      article = article.replace('{{driverRows}}', rows.join(''))
    }
  } else {
    const slugs = new Set()
    let sectionId
    const md = new Marked({ renderer: {
      code({ lang, text }) {
        if (!lang?.startsWith('sql run ')) return false
        return example('type-' + sectionId, [lang.slice(8), text])
      },
      blockquote({ tokens }) {
        const body = this.parser.parse(tokens)
        const alert = /^<p>\[!(NOTE|TIP|IMPORTANT|WARNING|CAUTION)\]\s+/.exec(body)
        if (!alert) return '<blockquote>' + body + '</blockquote>'
        return editorial({ kind: 'callout', tone: alertTones[alert[1]], html: body.replace(alert[0], '<p>') })
      },
      heading({ tokens, depth, text }) {
        const base = headingId(text)
        let id = base
        for (let i = 1; slugs.has(id); i++) id = base + '-' + i
        slugs.add(id)
        if (depth === 2) sectionId = id
        return `<h${depth} id="${id}">${this.parser.parseInline(tokens)}</h${depth}>`
      },
    }, walkTokens(token) {
      if (token.type !== 'link' || !token.href.startsWith('/')) return
      const [source, anchor] = token.href.split('#')
      const path = referencePaths.get(source)
      token.href = (path ? href(path) : archive + source.slice(1)) + (anchor ? '#' + anchor : '')
    } })
    // Place the executable companion after the introduction, before the API reference.
    const start = page.body.search(/^## /m)
    const introduction = start < 0 ? '' : page.body.slice(0, start)
    const reference = start < 0 ? page.body : page.body.slice(start)
    const id = exampleFor(page.family, page.slug)
    const guide = page.family === 'types' ? typeGuides[page.slug] : undefined
    const practice = guide ? '<h2 id="in-practice">' + escape(guide.task) + '</h2><p>' + guide.why + '</p>' : ''
    const note = guide ? guide.try
      : id === 'topology' ? 'Sort the first six outbound flight legs. This directed subgraph admits a topological order. The full flight network contains return flights and cycles.'
      : Object.hasOwn(graphActions, id) ? 'The query reads directed edges from the local flight_network graph. The explorer computes this visualization from those edges.'
      : page.family === 'graph' ? 'Inspect flights leaving Lisbon in the same local RedDB database used by the itinerary planner. The graph commands below use the RedDB server.'
      : 'Explore the calculation in local SQL. The native index and acceleration features below use the RedDB server.'
    const companion = editorial({
      kind: 'callout', tone: guide ? 'info' : 'neutral', title: guide ? 'Try it' : 'What runs in the browser',
      html: '<p>' + note + '</p>',
    })
    article = '<h1>' + escape(page.title) + '</h1>' + md.parse(introduction) + practice + companion
      + example(id) + md.parse(reference)
    article = article.replaceAll('<table>', '<div class="table-scroll"><table>').replaceAll('</table>', '</table></div>')
  }
  article = article.replace(/<mark>(.*?)<\/mark>/g, (_, html) => editorial({ kind: 'highlight', variant: 'mark', html }))
  const rail = sections.map(s => {
    const label = escape(s.label)
    const caption = s.compactLabel
      ? `<span class="rail-full">${label}</span><span class="rail-short">${escape(s.compactLabel)}</span>`
      : label
    const current = s.id === page.section ? ' class="selected" aria-current="location"' : ''
    return `<a href="${href(pagePath(s.entry))}" aria-label="${label}"${current}>${icon(s.icon)}<span data-sidebar-rail-label>${caption}</span></a>`
  }).join('')
  const anchors = [...article.matchAll(/<h2 id="([^"]+)">([\s\S]*?)<\/h2>/g)].map(([, id, title]) =>
    '<a href="#' + id + '">' + title.replace(/<[^>]+>/g, '') + '</a>')
  const toc = anchors.length ? '<details class="article-toc"><summary>On this page</summary><nav aria-label="On this page">'
    + anchors.join('') + '</nav></details>' : ''
  const breadcrumbs = section && hero.breadcrumbs([
    { id: 'docs', label: 'Docs', href: root },
    { id: section.id, label: section.label, href: href(pagePath(section.entry)), current: page.path === pagePath(section.entry) },
    ...(page.group ? [{ id: page.file, label: page.title, current: true }] : []),
  ])
  let content = article
  if (page.file === 'collection-models') {
    // Keep old deep links outside the indexed prose.
    const bookmarks = collectionPages.flatMap(item => item.moved.map((id, i) =>
      `<a class="moved-section" id="${id}" href="${href(item.path)}${i ? '#' + id : ''}">${escape(item.title)}</a>`))
    content = editorial({ kind: 'prose', html: article }) + bookmarks.join('')
  } else if (page.path) {
    content = readerColumns(article, editorial, { inlineNotes: page.section === 'collections' })
  }
  // Render after pairing so the source pre stays with its introduction. Keep search on plain code.
  if (page.path) content = content.replace(/<pre><code(?: class="language-([\w-]+)")?>([\s\S]*?)<\/code><\/pre>/g,
    (_, language, source) => editorial({ kind: 'code', language, html: decodeHTML(source) }))
  const readerParts = { root, breadcrumbs, article: content, footerNotices, railFrame, rail, panelFrame, nav, toc, archiveTree: archive.replace('/blob/', '/tree/') }
  const values = { canonical: escape(canonical(page)), signup, skipLink: hero.skipLink, primary: controls.primary, title: escape(page.title + (page.path ? ' · RedDB Docs' : '')), root, description: escape(page.summary),
    content: page.path ? reader.replace(/{{(\w+)}}/g, (_, key) => readerParts[key]) : article,
    pageClass: page.section === 'introduction' ? 'reader guide' : page.path ? 'reader' : 'landing',
    density: 'comfortable', searchConfig,
    pageStyles: page.path ? '' : '<link rel="stylesheet" href="./hero.css"><link rel="stylesheet" href="./landing.css">',
    legacy: page.path ? '' : '<script src="./legacy-links.js" defer></script>' }
  if (page.file === 'nano-esp32') {
    values.pageStyles = '<link rel="stylesheet" href="./installer.css"><script type="module" src="./installer.js"></script>'
  }
  const dest = resolve(output, page.path, 'index.html')
  await mkdir(dirname(dest), { recursive: true })
  const html = layout
    .replace(/{{#reader}}([\s\S]*?){{\/reader}}/g, (_, content) => page.path ? content : '')
    .replace(/{{(\w+)}}/g, (_, key) => values[key])
  await writeFile(dest, html)
  const fullText = ['types', 'algorithms', 'guide', 'reference'].includes(sectionPath) || ['engine', 'deployment'].includes(page.file)
  searchPages.push({ path: page.path, title: escape(page.title), article, fullText })
}

// GitHub Pages serves a static entry for each previous route. Bookmarks retain
// their query and heading, and crawlers index only the destination page.
for (const page of pages.filter(page => page.path.startsWith('guide/') && !page.path.startsWith('guide/collection-models/'))) {
  const oldPath = page.file === 'getting-started' ? 'getting-started' : page.path.replace('guide/', 'getting-started/')
  const aliases = page.file === 'getting-started' ? [oldPath, 'guide'] : [oldPath]
  for (const alias of aliases) {
    const to = relative(resolve(output, alias), resolve(output, page.path)).split(sep).join('/') + '/'
    const directory = resolve(output, alias)
    await mkdir(directory, { recursive: true })
    await writeFile(resolve(directory, 'index.html'), `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><title>${escape(page.title)} · RedDB Docs</title>
<meta name="robots" content="noindex"><link rel="canonical" href="${escape(canonical(page))}">
<script>location.replace(${JSON.stringify(to)} + location.search + location.hash)</script>
<noscript><meta http-equiv="refresh" content="0; url=${to}"></noscript></head>
<body><a href="${to}">${escape(page.title)}</a></body></html>`)
  }
}

// Generate discovery metadata from the same routes as the reader, excluding redirects.
const locations = pages.map(page => `  <url><loc>${escape(canonical(page))}</loc></url>`)
await writeFile(resolve(output, 'sitemap.xml'), `<?xml version="1.0" encoding="UTF-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
${locations.join('\n')}
</urlset>
`)
await writeFile(resolve(output, 'robots.txt'), `User-agent: *
Allow: /

Sitemap: ${docsOrigin}sitemap.xml
`)

await writeSearchIndex(searchPages.filter(page => page.fullText), output)
if (hybrid) await buildHybridSearch(searchPages, output)
await cp(resolve(docs, 'site'), output, { recursive: true })
for (const [file, source] of Object.entries(designSystemAssets)) {
  await cp(resolve(repo, 'vendor/ds', source), resolve(output, 'vendor/design-system', file))
}
const nano = resolve(output, 'guide/nano-esp32')
await cp(fileURLToPath(import.meta.resolve('esptool-js/bundle.js')), resolve(nano, 'esptool.js'))
await cp(fileURLToPath(import.meta.resolve('esptool-js/LICENSE')), resolve(nano, 'esptool-LICENSE.txt'))
await writeFile(resolve(nano, 'firmware.json'), '[]\n')
// The reader uses the SDK assets. Keep the docs redirect and retirement worker
// from docs/site/browser instead of publishing the standalone demo entry points.
const browserDist = resolve(repo, 'packages/browser-example/dist')
const demoEntries = new Set(['index.html', 'service-worker.js'])
await cp(browserDist, resolve(output, 'browser'), {
  recursive: true, filter: source => !demoEntries.has(relative(browserDist, source)),
})
// Use this build's assets, even if output still contains files from an older build.
const lab = 'types/flight-fares/'
const worker = 'fare-api-worker.js'
const template = await readFile(resolve(output, lab, worker), 'utf8')
const syntax = []
const assets = ['docs.css', 'appearance.css', 'workspace.js', 'search.js', 'webmcp.js',
  'search-headings.json', ...Object.keys(designSystemAssets).map(file => 'vendor/design-system/' + file)]
for (const [source, prefix] of [
  [browserDist, 'browser/'],
  [resolve(docs, 'site/vendor/design-system'), 'vendor/design-system/'],
]) {
  for (const entry of await readdir(source, { recursive: true, withFileTypes: true })) {
    // Download the sample only after confirmation. Offline labs reopen the user's OPFS file.
    if (!entry.isFile() || entry.name.startsWith('flight-sample.rdb-')) continue
    const parts = relative(source, resolve(entry.parentPath, entry.name)).split(sep)
    if (source === browserDist && demoEntries.has(parts.join('/'))) continue
    // The Pages artifact excludes hidden files and directories.
    if (parts.some(part => part.startsWith('.'))) continue
    const file = prefix + parts.join('/')
    if (file.startsWith('browser/assets/syntax/')) syntax.push(file)
    else assets.push(file)
  }
}
const syntaxWorker = await readFile(resolve(repo, 'packages/browser-example/src/syntax-worker.js'), 'utf8')
syntax.sort()
const sharedRevision = createHash('sha256').update(template).update(syntaxWorker).update(JSON.stringify(syntax))
for (const file of assets.sort()) sharedRevision.update(file).update(await readFile(resolve(output, file)))
const restWorker = await readFile(resolve(repo, 'packages/browser-example/src/rest-worker.js'), 'utf8')
for (const scope of [lab, 'algorithms/', 'lab/rest/']) {
  const root = relative(resolve(output, scope), output).split(sep).join('/') + '/'
  const entry = scope + 'fare-db-worker.js'
  if (scope !== lab) await writeFile(resolve(output, entry), `import '${root}browser/fare-db-worker.js'\n`)
  const localApi = scope === 'lab/rest/' ? restWorker : ''
  const revision = sharedRevision.copy().update(localApi)
  const pageFiles = [scope + 'index.html', entry]
  for (const file of pageFiles) revision.update(file).update(await readFile(resolve(output, file)))
  const onDemand = syntaxWorker.replace('__SYNTAX_FILES__', JSON.stringify(syntax.map(file => root + file)))
  await writeFile(resolve(output, scope, worker), localApi + '\n' + onDemand + '\n' + template.replace('__FARE_REVISION__', revision.digest('hex').slice(0, 20))
    .replace('__FARE_ASSETS__', JSON.stringify([...pageFiles, ...assets].map(file => root + file)))
    .replace('__SERVE_FARES__', JSON.stringify(scope === lab)))
}
await cp(resolve(docs, 'legacy/llms.txt'), resolve(output, 'llms.txt'))
console.log(`Built ${pages.length} documentation pages in ${output}`)
