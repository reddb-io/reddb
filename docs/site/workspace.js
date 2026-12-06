const mobile = matchMedia('(max-width: 48rem)')
const sidebar = document.querySelector('#sidebar')
const main = document.querySelector('main')
const menuToggle = main.querySelector('[data-menu]')
let desktopMenu = true
try { desktopMenu = sessionStorage.getItem('reddb-docs-contents') !== 'closed' } catch {}
let mobileMenu = false

function syncPanels() {
  const showMenu = mobile.matches ? mobileMenu : desktopMenu
  if (sidebar) {
    document.body.classList.toggle('menu-closed', !showMenu)
    for (const button of document.querySelectorAll('[data-menu]')) button.setAttribute('aria-expanded', String(showMenu))
  }
  main.inert = mobile.matches && showMenu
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
// In-page links from either the menu or search should reveal their target.
document.addEventListener('click', event => {
  if (mobileMenu && event.composedPath().some(node => node instanceof HTMLAnchorElement && node.origin === location.origin && node.pathname === location.pathname && node.hash)) toggleMenu()
}, true)
mobile.addEventListener('change', () => { mobileMenu = false; syncPanels() })
syncPanels()
document.addEventListener('keydown', event => {
  if (event.key === 'Escape' && mobile.matches && mobileMenu) toggleMenu()
})
