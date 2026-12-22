import { fileURLToPath } from 'node:url'
import { svelte } from '@sveltejs/vite-plugin-svelte'
import tailwindcss from '@tailwindcss/vite'
import { createServer } from 'vite'

// Prerender the native components so both actions work before any client JS loads.
export async function renderDocsHero(props) {
  const server = await createServer({
    configFile: false,
    root: fileURLToPath(new URL('../', import.meta.url)),
    plugins: [tailwindcss(), svelte({ configFile: fileURLToPath(new URL('../../../svelte.config.js', import.meta.url)) })],
    server: { middlewareMode: true, hmr: false, watch: null },
  })
  try {
    const { default: Landing } = await server.ssrLoadModule('/src/DocsLanding.svelte')
    const { default: Editorial } = await server.ssrLoadModule('/src/DocsEditorial.svelte')
    const { sidebarNavigation, sidebarPanelFrame, sidebarRailFrame } = await server.ssrLoadModule('@reddb-io/design-system/app/recipes')
    const { Breadcrumbs, SkipLink } = await server.ssrLoadModule('@reddb-io/design-system/base')
    const { button, input, label, select } = await server.ssrLoadModule('@reddb-io/design-system/base/recipes')
    const { render } = await server.ssrLoadModule('svelte/server')
    const { default: css } = await server.ssrLoadModule('/src/docs-hero.css?inline')
    const { default: appearance } = await server.ssrLoadModule('/src/docs-appearance.css?inline')
    const landing = items => render(Landing, { props: { ...props, items } }).body
    const editorial = props => render(Editorial, { props }).body
    const breadcrumbs = items => render(Breadcrumbs, { props: { items, overflow: 'wrap' } }).body
    const skipLink = render(SkipLink, { props: { href: '#content' } }).body
    // Static form controls keep their native submission, keyboard and disabled behavior.
    const controls = {
      primary: button({ variant: 'primary', size: 'sm' }),
      button: button({ size: 'sm' }), input: input({ size: 'sm' }),
      select: select({ size: 'sm' }), label: label(),
    }
    return { landing, css, appearance, editorial, breadcrumbs, skipLink, controls,
      railFrame: sidebarRailFrame({ showLabels: true }),
      panelFrame: sidebarPanelFrame({ theme: 'application' }),
      sidebarHeading: sidebarNavigation().heading() }
  } finally {
    await server.close()
  }
}
