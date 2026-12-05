import { mount } from 'svelte'
import DocsTools from './DocsTools.svelte'
import DocsNavigation from './DocsNavigation.svelte'
import styles from './docs-tools.css?inline'

const sheet = new CSSStyleSheet()
sheet.replaceSync(styles)
function surface(host: HTMLElement, density: 'tiny' | 'comfortable') {
  const shadow = host.attachShadow({ mode: 'open' })
  shadow.adoptedStyleSheets = [sheet]
  const target = document.createElement('div')
  target.dataset.theme = 'application'
  target.dataset.density = density
  target.dataset.colorScheme = 'light'
  shadow.append(target)
  return target
}
mount(DocsTools, { target: surface(document.querySelector('#docs-tools')!, 'tiny') })

// Keep the static links as the no-script version and the source of truth for routes.
for (const nav of document.querySelectorAll<HTMLElement>('.rail, #sidebar .nav-group')) {
  const anchors = [...nav.querySelectorAll('a')]
  const links = anchors.map(a => ({ id: a.href, href: a.href, label: a.textContent!.trim() }))
  const currentId = anchors.find(a => a.matches('.selected, [aria-current="page"]'))?.href ?? ''
  const rail = nav.classList.contains('rail')
  const label = rail ? nav.getAttribute('aria-label')! : nav.querySelector('h3')!.textContent!
  const host = document.createElement('div')
  host.className = nav.className
  mount(DocsNavigation, { target: surface(host, 'comfortable'), props: { links, currentId, label, rail } })
  nav.replaceWith(host)
}
