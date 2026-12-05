import { analyzeGraph } from './graph.js'

const mobile = matchMedia('(max-width: 48rem)')
const overlay = matchMedia('(max-width: 74rem)')
const sidebar = document.querySelector('#sidebar')
const drawer = document.querySelector('#console')
const main = document.querySelector('main')
const editor = document.querySelector('#sql')
const execute = document.querySelector('#execute')
const status = document.querySelector('#status')
const result = document.querySelector('#result')
const count = document.querySelector('#row-count')
const endpoints = document.querySelector('#endpoints')
const hint = document.querySelector('#scope')
const engineURL = new URL('browser/docs-engine.js', new URL(document.body.dataset.root, document.baseURI))
const menuToggle = main.querySelector('[data-menu]')
let desktopMenu = true
try { desktopMenu = sessionStorage.getItem('reddb-docs-contents') !== 'closed' } catch {}
let mobileMenu = false
let opener
let running = false
let graphMode

function syncPanels() {
  const showMenu = mobile.matches ? mobileMenu : desktopMenu
  if (sidebar) {
    document.body.classList.toggle('menu-closed', !showMenu)
    for (const button of document.querySelectorAll('[data-menu]')) button.setAttribute('aria-expanded', String(showMenu))
    sidebar.inert = !drawer.hidden && overlay.matches
  }
  for (const button of document.querySelectorAll('[data-console]')) button.setAttribute('aria-expanded', String(!drawer.hidden))
  main.inert = (!drawer.hidden && overlay.matches) || (mobile.matches && showMenu)
}

function showConsole(show, trigger) {
  if (show && drawer.hidden) opener = trigger
  drawer.hidden = !show
  if (show) mobileMenu = false
  syncPanels()
  if (show) editor.focus()
  else (opener?.isConnected ? opener : document.querySelector('.console-toggle')).focus()
}

function toggleMenu() {
  if (mobile.matches) mobileMenu = !mobileMenu
  else {
    desktopMenu = !desktopMenu
    try { sessionStorage.setItem('reddb-docs-contents', desktopMenu ? 'open' : 'closed') } catch {}
  }
  syncPanels()
  if (mobile.matches && mobileMenu) sidebar.querySelector('button').focus()
  else menuToggle.focus()
}

for (const b of document.querySelectorAll('[data-menu]')) b.addEventListener('click', toggleMenu)
sidebar?.addEventListener('click', event => {
  if (mobileMenu && event.target.closest('a[href^="#"]')) toggleMenu()
})
for (const b of document.querySelectorAll('[data-console]')) b.addEventListener('click', () => showConsole(drawer.hidden, b))
mobile.addEventListener('change', () => { mobileMenu = false; syncPanels() })
overlay.addEventListener('change', syncPanels)
syncPanels()

function showRows({ columns, rows }) {
  const table = document.createElement('table')
  const head = table.createTHead().insertRow()
  for (const name of columns) {
    const th = document.createElement('th')
    th.scope = 'col'
    th.textContent = name
    head.append(th)
  }
  const body = table.createTBody()
  // Keep large ad hoc results from allocating a DOM node for every database cell.
  for (const row of rows.slice(0, 100)) {
    const tr = body.insertRow()
    for (const value of row) tr.insertCell().textContent = typeof value === 'string' ? value : JSON.stringify(value)
  }
  result.replaceChildren(table)
  count.textContent = rows.length > 100 ? 'Showing 100 of ' + rows.length : rows.length + (rows.length === 1 ? ' row' : ' rows')
  return count.textContent
}

async function run() {
  if (running || !editor.value.trim()) return
  running = true
  const controls = document.querySelectorAll('[data-run], #execute')
  controls.forEach(button => { button.disabled = true })
  const sql = editor.value
  const mode = graphMode
  const source = document.querySelector('#source').value
  const target = document.querySelector('#target').value
  status.textContent = 'Running…'
  result.replaceChildren()
  count.textContent = ''
  const started = performance.now()
  try {
    const engine = await import(engineURL.href)
    const data = await engine.query(sql)
    const summary = showRows(mode ? analyzeGraph(mode, data, source, target) : data)
    status.textContent = summary + ' · ' + Math.round(performance.now() - started) + ' ms'
  } catch (error) {
    const message = document.createElement('p')
    message.className = 'error'
    message.textContent = [error.code, error.message ?? String(error)].filter(Boolean).join(' · ')
    result.replaceChildren(message)
    status.textContent = 'Query failed'
  } finally {
    running = false
    controls.forEach(button => { button.disabled = false })
  }
}

function setMode(mode, label) {
  graphMode = mode
  endpoints.hidden = mode !== 'bfs'
  execute.textContent = '▷  ' + (label || 'Run query')
  hint.textContent = mode ? 'RedDB reads the edges in Wasm. JavaScript computes the graph result.' : 'Runs in a local RedDB WebAssembly worker.'
  document.querySelector('#sql-only').hidden = !mode
}

for (const button of document.querySelectorAll('[data-run]')) {
  button.addEventListener('click', () => {
    const example = button.closest('[data-example]')
    editor.value = example.querySelector('code').textContent
    document.querySelector('#source').value = 'Harbor'
    document.querySelector('#target').value = 'Observatory'
    setMode(example.dataset.graph && example.dataset.example, example.dataset.graph)
    showConsole(true, button)
    void run()
  })
}
document.querySelector('#sql-only').addEventListener('click', () => { setMode(); editor.focus() })
execute.addEventListener('click', run)
document.addEventListener('keydown', event => {
  if (!drawer.hidden && (event.ctrlKey || event.metaKey) && event.key === 'Enter') {
    event.preventDefault()
    void run()
  }
  if (event.key !== 'Escape') return
  if (!drawer.hidden) showConsole(false)
  else if (mobile.matches && mobileMenu) toggleMenu()
})
