// Refresh previously installed labs from ordinary reader pages too. An older
// worker may still control the next Algorithms visit while another tab is open.
if (navigator.onLine && navigator.serviceWorker) {
  const root = new URL(document.body.dataset.root, document.baseURI)
  const labs = ['algorithms/', 'types/flight-fares/', 'lab/rest/'].map(path => new URL(path + 'fare-api-worker.js', root).href)
  navigator.serviceWorker.getRegistrations().then(registrations => {
    for (const registration of registrations) {
      if (labs.includes(registration.active?.scriptURL)) registration.update().catch(() => {})
    }
  }).catch(() => {})
}

const mobile = matchMedia('(max-width: 48rem)')
// Preserve section bookmarks when an example moves to a different guide.
function followMovedSection() {
  const link = document.getElementById(location.hash.slice(1))
  if (link?.matches('a.moved-section')) {
    const destination = new URL(link.href)
    destination.search = location.search
    location.replace(destination.href)
  }
}
followMovedSection()
window.addEventListener('hashchange', followMovedSection)
const sidebar = document.querySelector('#sidebar')
const main = document.querySelector('main')
const disclosure = () => sidebar?.shadowRoot?.querySelector('[data-sidebar-toggle]')
let desktopMenu = true
let mobileMenu = false
let openOnArrival = false
try {
  desktopMenu = sessionStorage.getItem('reddb-docs-contents') !== 'closed'
  openOnArrival = sidebar && sessionStorage.getItem('reddb-docs-open-section') === location.pathname
  sessionStorage.removeItem('reddb-docs-open-section')
} catch {}

function syncPanels() {
  const showMenu = mobile.matches ? mobileMenu : desktopMenu
  if (sidebar) {
    document.body.classList.toggle('menu-closed', !showMenu)
    // SidebarPanel owns its disclosure. Restore it through the same action as a click.
    const toggle = disclosure()
    if (!mobile.matches && toggle && toggle.getAttribute('aria-expanded') !== String(showMenu)) toggle.click()
  }
  document.dispatchEvent(new Event('reddb:contents-state'))
  main.inert = mobile.matches && showMenu
}

function setMenu(open) {
  if (mobile.matches) {
    mobileMenu = open
    if (open) document.dispatchEvent(new Event('reddb:open-contents'))
  } else {
    desktopMenu = open
    try { sessionStorage.setItem('reddb-docs-contents', desktopMenu ? 'open' : 'closed') } catch {}
  }
  syncPanels()
  const focusTarget = mobile.matches
    ? open ? sidebar.shadowRoot?.querySelector('button') : document.querySelector('#docs-tools').shadowRoot?.querySelector('[data-navigation-item="contents"]')
    : disclosure()
  focusTarget?.focus({ preventScroll: true })
}

function toggleMenu() { setMenu(!(mobile.matches ? mobileMenu : desktopMenu)) }

document.addEventListener('reddb:toggle-contents', toggleMenu)
document.addEventListener('reddb:sidebar-ready', syncPanels)
document.addEventListener('click', event => {
  if (event.defaultPrevented || event.button !== 0 || event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return
  const path = event.composedPath()
  const toggle = disclosure()
  if (toggle && path.includes(toggle)) {
    queueMicrotask(() => {
      const open = toggle.getAttribute('aria-expanded') === 'true'
      if (open !== desktopMenu) setMenu(open)
    })
    return
  }
  const link = path.find(node => node instanceof HTMLAnchorElement)
  if (!link || link.origin !== location.origin) return
  if (path.some(node => node instanceof Element && node.matches('.rail, .section-picker, [data-bottom-navigation]'))) {
    if (document.body.classList.contains('menu-closed') && link.matches('.selected, [aria-current="page"]')) {
      event.preventDefault()
      setMenu(true)
    } else {
      // Let the link navigate; open the destination's menu once, including on mobile.
      try { sessionStorage.setItem('reddb-docs-open-section', link.pathname) } catch {}
    }
  } else if (mobileMenu && link.pathname === location.pathname && link.hash) {
    setMenu(false)
  }
})
mobile.addEventListener('change', () => { mobileMenu = false; syncPanels() })
function closeMobileMenu() {
  if (mobile.matches && mobileMenu) { mobileMenu = false; syncPanels() }
}
document.addEventListener('reddb:open-console', closeMobileMenu)
document.addEventListener('reddb:open-search', closeMobileMenu)
if (openOnArrival) setMenu(true)
else syncPanels()
document.addEventListener('keydown', event => {
  if (event.key === 'Escape' && mobile.matches && mobileMenu && !event.defaultPrevented &&
    !event.composedPath().some(node => node instanceof HTMLDialogElement && node.open)) setMenu(false)
})
