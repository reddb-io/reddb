import { mount, type ComponentProps } from 'svelte'
import { BookOpen, Database, Home, Network } from '@lucide/svelte'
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
const icons: Record<string, typeof Home> = { Overview: Home, Guide: BookOpen, Types: Database, Algorithms: Network }
let navigation: ComponentProps<typeof DocsTools>['navigation']

// Keep the static links as the no-script version and the source of truth for routes.
for (const nav of document.querySelectorAll<HTMLElement>('.rail, #sidebar .nav-group')) {
  const anchors = [...nav.querySelectorAll('a')]
  const rail = nav.classList.contains('rail')
  const items = anchors.map(a => {
    const label = a.textContent!.trim()
    return { id: a.href, href: a.href, label, icon: rail ? icons[label] : undefined }
  })
  const currentId = anchors.find(a => a.matches('.selected, [aria-current="page"]'))?.href ?? ''
  const label = rail ? nav.getAttribute('aria-label')! : nav.querySelector('h3')!.textContent!
  const host = document.createElement('div')
  host.className = nav.className
  const props = { items, currentId, label, rail }
  if (rail) navigation = props
  mount(DocsNavigation, { target: surface(host, 'comfortable'), props })
  nav.replaceWith(host)
}
mount(DocsTools, { target: surface(document.querySelector('#docs-tools')!, 'tiny'), props: { navigation } })
