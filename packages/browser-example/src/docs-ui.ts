import { mount, type ComponentProps } from 'svelte'
import { writable } from 'svelte/store'
import ConsentBanner from '../vendor/docs-ds/rio-consent/ConsentBanner.svelte'
import { startDocsMeasurement } from './docs-measurement'
import DocsSearch from './DocsSearch.svelte'
import inverseLogo from '../../../vendor/ds/kits/base/src/marks/reddb-horizontal-inverse.svg?url'
import QuickPreferences from './QuickPreferences.svelte'
import styles from './docs-tools.css?inline'

export const compactRail = writable(document.body.dataset.density === 'compact')
const surfaces = new Map<HTMLElement, string>()

const sheet = new CSSStyleSheet()
sheet.replaceSync(styles)
export function surface(host: HTMLElement, density: string) {
  const shadow = host.attachShadow({ mode: 'open' })
  shadow.adoptedStyleSheets = [sheet]
  const target = document.createElement('div')
  target.dataset.theme = 'application'
  if (host.id === 'docs-tools' || host.hasAttribute('data-rest-lab')) target.dataset.motion = 'tactile'
  const choice = document.body.dataset.density
  target.dataset.density = choice && choice !== 'comfortable' ? choice : density
  target.dataset.colorScheme = document.body.dataset.colorScheme
  if (host.id === 'docs-tools') target.className = 'tools-root'
  if (host.id === 'sidebar') target.className = 'h-full'
  surfaces.set(target, density)
  shadow.append(target)
  return target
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
