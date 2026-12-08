const root = new URL('./', import.meta.url)

// Registration is cheap. Pagefind loads only when someone requests a section.
async function index() {
  const api = await import('./pagefind/pagefind.js')
  await api.options({ baseUrl: root.pathname })
  return api
}

const tools = [
  {
    name: 'search_reddb_docs',
    description: 'Find up to five published RedDB reference sections by API name, collection model, column type, algorithm or behavior. Read a match with read_reddb_section.',
    inputSchema: {
      type: 'object', properties: { query: { type: 'string', minLength: 1, maxLength: 256 } },
      required: ['query'], additionalProperties: false,
    },
    async execute({ query }) {
      if (typeof query !== 'string' || !query.trim() || query.length > 256) throw new Error('Enter a search term of 1 to 256 characters.')
      const { results } = await (await index()).search(query.trim())
      return { matches: await Promise.all(results.slice(0, 5).map(async hit => {
        const record = await hit.data()
        return { section: hit.id, title: record.meta.title, url: new URL(record.url, root).href }
      })) }
    },
  },
  {
    name: 'read_reddb_section',
    description: 'Read the full indexed text of one reference section. Pass the section ID from search_reddb_docs. Includes the source URL and the linked lab when present.',
    inputSchema: {
      type: 'object', properties: { section: { type: 'string', description: 'Section ID returned by search_reddb_docs.' } },
      required: ['section'], additionalProperties: false,
    },
    async execute({ section }) {
      const { results } = await (await index()).search(null)
      const hit = results.find(record => record.id === section)
      if (!hit) throw new Error('Unknown section. Search the current documentation again.')
      const record = await hit.data()
      const url = new URL(record.url, root)
      return { title: record.meta.title, url: url.href, text: record.content,
        ...(record.meta.lab && { lab: new URL(record.meta.lab, url).href }) }
    },
  },
]

// Chromium previews before 150 exposed the registry on navigator.
const context = document.modelContext ?? navigator.modelContext
if (context?.registerTool) {
  for (const tool of tools) {
    try { await context.registerTool({ ...tool, annotations: { readOnlyHint: true } }) }
    catch (error) { console.warn('WebMCP registration failed for ' + tool.name, error) }
  }
}
