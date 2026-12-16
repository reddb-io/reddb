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
    const { default: Hero } = await server.ssrLoadModule('/src/DocsHero.svelte')
    const { default: Editorial } = await server.ssrLoadModule('/src/DocsEditorial.svelte')
    const { sidebarNavigation } = await server.ssrLoadModule('@reddb-io/design-system/app/recipes')
    const { render } = await server.ssrLoadModule('svelte/server')
    const { default: css } = await server.ssrLoadModule('/src/docs-hero.css?inline')
    const { default: appearance } = await server.ssrLoadModule('/src/docs-appearance.css?inline')
    const editorial = props => render(Editorial, { props }).body
    return { html: render(Hero, { props }).body, css, appearance, editorial, sidebarHeading: sidebarNavigation().heading() }
  } finally {
    await server.close()
  }
}
