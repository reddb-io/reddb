import { fileURLToPath } from 'node:url'
import { createRequire } from 'node:module'
import { defineConfig } from 'vite'
import { prepareFlightSample } from './scripts/prepare-flight-sample.ts'
import { svelte } from '@sveltejs/vite-plugin-svelte'
import tailwindcss from '@tailwindcss/vite'

export default defineConfig({
  define: { __DOCS_CLOUD__: process.env.REDDB_DOCS_CLOUD === '1' },
  plugins: [{ name: 'flight-sample', async config() {
    const sizes = await prepareFlightSample(fileURLToPath(new URL('.', import.meta.url)))
    return { define: { __FLIGHT_SAMPLE_SIZE__: JSON.stringify(sizes) } }
  } }, tailwindcss(), svelte({ configFile: fileURLToPath(new URL('../../svelte.config.js', import.meta.url)) })],
  build: {
    assetsInlineLimit: 0,
    rolldownOptions: {
      input: {
        'fare-db-worker': createRequire(import.meta.url).resolve('@reddb-io/browser/worker'),
        playground: fileURLToPath(new URL('./index.html', import.meta.url)),
        'docs-ui': fileURLToPath(new URL('./src/docs-ui.ts', import.meta.url)),
        'docs-reader': fileURLToPath(new URL('./src/docs-reader.ts', import.meta.url)),
        'docs-engine': fileURLToPath(new URL('./src/docs-engine.ts', import.meta.url)),
      },
      preserveEntrySignatures: 'strict',
      output: {
        entryFileNames: chunk => ['docs-engine', 'docs-ui', 'docs-reader', 'fare-db-worker'].includes(chunk.name) ? '[name].js' : 'assets/[name]-[hash].js',
        // Give both offline installers a stable way to recognise optional syntax chunks.
        chunkFileNames: chunk => chunk.moduleIds.some(id => id.replaceAll('\\', '/').includes('/highlight.js/'))
          ? 'assets/syntax/[name]-[hash].js' : 'assets/[name]-[hash].js',
      },
    },
  },
})
