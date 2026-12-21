import { execFileSync } from 'node:child_process'
import { createHash } from 'node:crypto'
import { mkdir, readFile, writeFile, rename, copyFile } from 'node:fs/promises'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { gzipSync, gunzipSync } from 'node:zlib'
import { parseFragment } from 'parse5'
import { decodeHTML } from 'entities'

const hash = bytes => createHash('sha256').update(bytes).digest('hex')
const file = name => fileURLToPath(new URL(name, import.meta.url))

// Read the rendered articles, before navigation, redirects or live data are
// attached. The cards on the landing and lab pages lack dedicated HTML IDs.
function sections({ path, article, title: pageTitle }) {
  const records = []
  let current
  function walk(node) {
    if (node.nodeName === '#text') {
      if (current) current.parts.push(node.value)
      return
    }
    const attr = name => node.attrs?.find(a => a.name === name)?.value
    if (['script', 'style', 'svg', 'nav', 'button', 'template'].includes(node.tagName)
        || attr('class')?.split(/\s+/).includes('reference-list')) return
    if (/^h[1-6]$/.test(node.tagName)) {
      current = { anchor: attr('id'), parts: [] }
      records.push(current)
      node.childNodes.forEach(walk)
      current.title = current.parts.join('').replace(/\s+/g, ' ').trim()
      current.parts = []
      return
    }
    node.childNodes?.forEach(walk)
  }
  walk(parseFragment(article))
  return records.map(({ anchor, title, parts }, i) => {
    const fragment = anchor ? '#' + anchor : i ? '#:~:text=' + encodeURIComponent(title) : ''
    const id = (path ? path + '/' : '') + fragment
    const label = i ? title + ' · ' + decodeHTML(pageTitle) : title
    return { id, label, body: parts.join(' ').replace(/\s+/g, ' ').trim() }
  })
}

export async function buildHybridSearch(pages, output) {
  const directory = join(output, 'search')
  await mkdir(directory, { recursive: true })
  const target = join(directory, 'engine.wasm')
  execFileSync('rustc', [file('engine.rs'), '--edition=2024', '--crate-type=cdylib',
    '--target=wasm32-unknown-unknown', '-Copt-level=s', '-Cpanic=abort', '-Cstrip=symbols', '-o', target],
    { stdio: 'inherit' })
  const wasm = await readFile(target)
  const packed = await readFile(file('potion.bin.gz'))
  const model = gunzipSync(packed)
  if (hash(model) !== 'f54b4d3777cb044f8e86665cd405d7f9a172f008dc4c9ebc3a486fc0408a926c') {
    throw Error('Unexpected docs search model. Check pack-model.mjs and the third-party license.')
  }
  const { instance: { exports: engine } } = await WebAssembly.instantiate(wasm)
  function send(bytes) {
    const offset = engine.input(bytes.length)
    new Uint8Array(engine.memory.buffer, offset, bytes.length).set(bytes)
  }
  send(model.subarray(model.indexOf(0) + 1))
  engine.load_model()
  const records = pages.flatMap(sections)
  records.push({ id: 'browser/', label: 'Browser playground', body: 'Run SQL in the browser with a local database.' })
  if (new Set(records.map(r => r.id)).size !== records.length) throw Error('Duplicate docs search destination')
  const vectors = Buffer.alloc(records.length * 256)
  for (const [i, row] of records.entries()) {
    const text = (row.label + '. ' + row.body).toLowerCase().normalize('NFD').replace(/\p{M}/gu, '')
    send(Buffer.from(text))
    const offset = engine.embed()
    vectors.set(new Uint8Array(engine.memory.buffer, offset, 256), i * 256)
  }
  // Little-endian count, signed byte vectors in catalog order, UTF-8 catalog.
  const count = Buffer.alloc(4)
  count.writeUInt32LE(records.length)
  const index = gzipSync(Buffer.concat([count, vectors, Buffer.from(JSON.stringify(records))]), { level: 9 })
  const manifest = { engine: hash(wasm), model: hash(packed), index: hash(index) }
  await rename(target, join(directory, manifest.engine + '.wasm'))
  await writeFile(join(directory, manifest.model + '.bin'), packed)
  await writeFile(join(directory, manifest.index + '.bin'), index)
  await copyFile(file('LICENSE.txt'), join(directory, 'LICENSE.txt'))
  await writeFile(join(directory, 'manifest.json'), JSON.stringify(manifest))
  console.log('Built offline search for %d sections', records.length)
}
