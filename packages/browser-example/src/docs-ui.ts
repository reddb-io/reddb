import { mount, type ComponentProps } from 'svelte'
import { BookOpen, Database, FlaskConical, Home, Library, Network } from '@lucide/svelte'
import DocsTools from './DocsTools.svelte'
import DocsNativeValues from './DocsNativeValues.svelte'
import type { Result } from './docs-graph'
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
const icons: Record<string, typeof Home> = { Overview: Home, Guide: BookOpen, 'Column types': Database, Algorithms: Network, Reference: Library, Lab: FlaskConical }
let navigation: ComponentProps<typeof DocsTools>['navigation']

// Keep the static links as the no-script version and the source of truth for routes.
for (const nav of document.querySelectorAll<HTMLElement>('.rail, #sidebar .nav-group')) {
  const anchors = [...nav.querySelectorAll('a')]
  const rail = nav.classList.contains('rail')
  const items = anchors.map(a => {
    const label = a.textContent!.trim()
    // Fragment links should keep the current lab inputs if its query string changes.
    const href = a.getAttribute('href')!
    return { id: a.href, href: href.startsWith('#') ? href : a.href, label, icon: rail ? icons[label] : undefined }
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
const inline = new Map<string, (value?: Result) => void>()
const tools = mount(DocsTools, { target: surface(document.querySelector('#docs-tools')!, 'tiny'), props: {
  navigation, showInline(example, value) {
    if (example) inline.get(example)?.(value)
    else for (const show of inline.values()) show()
  },
} })
for (const host of document.querySelectorAll<HTMLElement>('[data-native-values]')) {
  const lab = mount(DocsNativeValues, { target: surface(host, 'comfortable'), props: { inspect: tools.inspectNative } })
  inline.set(host.dataset.nativeValues!, lab.show)
}
