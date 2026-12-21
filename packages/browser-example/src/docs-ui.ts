import { mount, type ComponentProps } from 'svelte'
import { writable } from 'svelte/store'
import { BookOpen, FlaskConical, Cpu, Layers, Plug, Server, Terminal, Type } from '@lucide/svelte'
import ConsentBanner from '../vendor/docs-ds/rio-consent/ConsentBanner.svelte'
import { startDocsMeasurement } from './docs-measurement'
import DocsTools from './DocsTools.svelte'
import RestLab from './RestLab.svelte'
import { listenRest } from './local-rest'
import DocsNativeValues from './DocsNativeValues.svelte'
import type { Result } from './docs-graph'
import DocsNavigation from './DocsNavigation.svelte'
import DocsSearch from './DocsSearch.svelte'
import inverseLogo from '../../../vendor/ds/kits/base/src/marks/reddb-horizontal-inverse.svg?url'
import QuickPreferences from './QuickPreferences.svelte'
import styles from './docs-tools.css?inline'

const compactRail = writable(document.body.dataset.density === 'compact')
const surfaces = new Map<HTMLElement, string>()

const sheet = new CSSStyleSheet()
sheet.replaceSync(styles)
function surface(host: HTMLElement, density: string) {
  const shadow = host.attachShadow({ mode: 'open' })
  shadow.adoptedStyleSheets = [sheet]
  const target = document.createElement('div')
  target.dataset.theme = 'application'
  if (host.id === 'docs-tools' || host.hasAttribute('data-rest-lab')) target.dataset.motion = 'tactile'
  target.dataset.density = density
  target.dataset.colorScheme = document.body.dataset.colorScheme
  if (host.id === 'docs-tools') target.className = 'tools-root'
  if (host.id === 'sidebar') target.className = 'h-full'
  surfaces.set(target, density)
  shadow.append(target)
  return target
}
const icons: Record<string, typeof BookOpen> = { Introduction: BookOpen, Collections: Layers, Types: Type, Queries: Terminal, Engine: Cpu, Drivers: Plug, Deployment: Server, Lab: FlaskConical }
let navigation: ComponentProps<typeof DocsTools>['navigation']

// Keep the static links as the no-script version and the source of truth for routes.
function readNavigation(nav: HTMLElement) {
  const rail = nav.classList.contains('rail')
  const anchors = [...nav.querySelectorAll<HTMLAnchorElement>(rail ? 'a' : '.nav-group a')]
  const items = anchors.map(a => {
    const label = a.textContent!.trim()
    // Fragment links should keep the current lab inputs if its query string changes.
    const href = a.getAttribute('href')!
    const group = a.closest('.nav-group')?.querySelector('h3')?.textContent?.trim()
    return { id: a.href, href: href.startsWith('#') ? href : a.href, label, group, icon: rail ? icons[label] : undefined }
  })
  const currentId = anchors.find(a => a.matches('.selected, [aria-current="page"]'))?.href ?? ''
  const label = rail ? nav.getAttribute('aria-label')! : 'Contents'
  return { items, currentId, label }
}
const rail = document.querySelector<HTMLElement>('.rail')
const sidebar = document.querySelector<HTMLElement>('#sidebar')
if (rail && sidebar) {
  const sections = readNavigation(rail)
  navigation = sections
  const menu = readNavigation(sidebar)
  const host = document.createElement('div')
  host.className = 'rail'
  rail.replaceWith(host)
  mount(DocsNavigation, { target: surface(host, 'comfortable'), props: { sections, compactRail } })
  sidebar.replaceChildren()
  sidebar.classList.add('native-panel')
  mount(DocsNavigation, { target: surface(sidebar, 'comfortable'), props: { sections, menu } })
}
// Size the drawer to the visible example track, including the outer page gutter.
const track = document.querySelector<HTMLElement>('.reader-examples')
const reader = document.querySelector<HTMLElement>('.reader main')
const toolsHost = document.querySelector<HTMLElement>('#docs-tools')
if (toolsHost && reader && track) {
  new ResizeObserver(() => {
    if (getComputedStyle(track.parentElement!).display === 'grid') {
      const width = document.documentElement.clientWidth - track.getBoundingClientRect().left
      toolsHost.style.setProperty('--docs-explorer-width', width + 'px')
    } else {
      toolsHost.style.removeProperty('--docs-explorer-width')
    }
  }).observe(reader)
}
if (toolsHost) {
  const inline = new Map<string, (value?: Result) => void>()
  const tools = mount(DocsTools, { target: surface(toolsHost, 'tiny'), props: {
    navigation, showInline(example, value) {
      if (example) inline.get(example)?.(value)
      else for (const show of inline.values()) show()
    },
  } })
  for (const host of document.querySelectorAll<HTMLElement>('[data-native-values]')) {
    const lab = mount(DocsNativeValues, { target: surface(host, 'comfortable'), props: { inspect: tools.inspectNative } })
    inline.set(host.dataset.nativeValues!, lab.show)
  }
}

if (location.hostname === 'docs.reddb.io' && navigator.onLine) {
  const essentialOnly = Boolean((navigator as Navigator & { globalPrivacyControl?: boolean }).globalPrivacyControl)
  startDocsMeasurement(essentialOnly)
  const host = document.createElement('div')
  document.body.append(host)
  mount(ConsentBanner, { target: surface(host, 'comfortable'), props: {
    advertising: false, essentialOnly,
    description: essentialOnly ? 'Your browser has requested essential cookies only.'
      : 'Allow Google Analytics to measure documentation visits and clicks on sign-up links? You can change your choice in Cookie settings.',
  } })
  const settings = document.querySelector<HTMLButtonElement>('[data-cookie-settings]')!
  settings.hidden = false
  settings.addEventListener('click', () => window.dispatchEvent(new Event('rdb:consent-open')))
}

const tour = document.querySelector<HTMLElement>('[data-model-tour]')
if (tour) {
  const target = surface(tour, 'comfortable')
  void import('./CollectionTour.svelte').then(({ default: CollectionTour }) => mount(CollectionTour, { target }))
}

const restLab = document.querySelector<HTMLElement>('[data-rest-lab]')
if (restLab) {
  listenRest()
  mount(RestLab, { target: surface(restLab, 'comfortable'), props: {
    async open() {
      const { prepareLabWorker } = await import('./docs-fares')
      await prepareLabWorker()
      const { connect } = await import('./docs-engine')
      return connect()
    },
  } })
}

export function mountSearch(target: HTMLElement, lookup: ComponentProps<typeof DocsSearch>['lookup']) {
  mount(DocsSearch, { target, props: { lookup } })
}

const preferences = document.querySelector('#docs-preferences')
if (preferences) {
  const logo = document.querySelector<HTMLImageElement>('.brand img')!
  const lightLogo = logo.src
  mount(QuickPreferences, { target: preferences, props: {
    target: document.body,
    theme: document.body.dataset.themeChoice,
    density: document.body.dataset.density,
    onchoice(key, value) {
      try { localStorage.setItem('reddb-docs-' + key, value) }
      catch { /* Preferences still work on this page if storage is disabled. */ }
    },
    onchange(scheme, density) {
      compactRail.set(density === 'compact')
      logo.src = scheme === 'dark' ? inverseLogo : lightLogo
      for (const [surface, defaultDensity] of surfaces) {
        surface.dataset.colorScheme = scheme
        surface.dataset.density = density === 'comfortable' ? defaultDensity : density
      }
    },
  } })
}
