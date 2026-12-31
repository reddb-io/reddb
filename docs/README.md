# RedDB documentation

Edit the landing page and reader content in [pages/](pages/). The [site builder](../packages/docs-site/build.mjs) combines the templates with selected type and algorithm references from [legacy/](legacy/). The archive also supplies the contract matrices and the public `/llms.txt` reference.

Use [the quickstart index](legacy/getting-started/quickstarts.md) to find the SQL examples exercised by the [Rust documentation tests](../tests/docs_getting_started_quickstarts.rs). Old site bookmarks still open the [archived guides](https://github.com/reddb-io/reddb/tree/f1106b7a210585016b21074b297acd1ff86eea21/docs/legacy). The [performance reports](https://github.com/reddb-io/reddb/tree/a125f50845650ce0dd3e9c05cf9833da17a5a037/docs/legacy/perf) and [raw runs](https://github.com/reddb-io/reddb/tree/a125f50845650ce0dd3e9c05cf9833da17a5a037/bench/results) are available together at the revision that recorded them. Keep new measurements under `target/` unless a regression check needs them.

## Design system

The reader, landing page and browser playground share the [Svelte kits](../vendor/ds/) pinned in the [design system manifest](../design-system.manifest.json). For an upgrade, update the pin and run the matching producer's `ds-sync` from the repository root. The browser build checks the receipt. The site builder copies [static assets](../packages/docs-site/design-system-assets.mjs) from the same files for offline use. Import components through `@reddb-io/design-system` subpaths. Keep the separately sourced consent banner under its own receipt.

Use Comfortable density and Expressive motion for the public site. The console, explorer and REST tool use Tactile motion. The console and explorer default to Tiny density. The kit honors reduced motion. Only reader pages include the Developer Console and Explore data action.

The reader uses `<article data-theme="article">` and the [editorial renderer](../packages/browser-example/src/DocsEditorial.svelte) uses `Prose` at its default measure. Mark an introductory paragraph with `<p data-lead>` and leave headings unstyled. Article sets the type hierarchy, inline code size and reading width. Keep Marketing on the landing page and Application on navigation and examples.

Keep page layout in the site styles. The reader owns the two columns, the sticky contents list, the no-script navigation and the width of the explorer drawer. LayerChart draws inside a shadow root, so the explorer supplies the missing path and axis styles there. Use kit props and snippets for controls. Avoid styling child elements inside a component or observing its DOM.

Use the Base Kit's `Skeleton` for pending query results and lazy views. Let the drawer open before rendering `rows="fill"` so the kit can measure the available space. When a visible status already announces the query, leave the skeleton decorative. Give a standalone placeholder a single `label`. Keep `Progress` for database setup and downloads.

The desktop reader uses the App Kit's labelled `SidebarRail` and resizable `SidebarPanel`. Both start at Comfortable. Use Quick preferences to compare Compact and Comfortable. Compact uses shorter labels for Intro, Models and Deploy so the rail keeps its native width. The kit controls item sizes, padding and the floating disclosure. The page reserves the panel's actual width and keeps static navigation as a fallback. On small screens, open Contents from `BottomNavigation`.

The reader and playground share the Host Explorer preferences composition with a `Popover` and two `ToggleGroup` controls. The documentation remembers explicit theme and density choices in local storage across pages. System follows the browser's color scheme. The standalone playground keeps its own page-local settings.

Use `{{page:getting-started}}` in a page template to link to the canonical route for that source page. Append a heading fragment after the placeholder for a section link. The navbar uses comfortable density on both the landing and reader pages.

Describe current behavior without RedDB release numbers or release-specific introductions. Use the stable image tag `:latest` in Docker exercises. Reserve `{{serverVersion}}` for link destinations that must match the published server, such as the license and Compose files.

## Composing a guide

Open with the problem and the decision the reader needs to make. Use an `h2` for each task and an `h3` for a choice within it. In a collection guide, keep the decision and any explanatory callout in the main column. Put the code immediately after the explanation. The builder pairs them on wide screens and preserves that order on phones. See [Graphs](pages/collections/graphs.html) for a comparison of hop count and cost.

Mark SQL blocks with `<pre><code class="language-sql">` in HTML or a fenced `sql` block in Markdown. The site builder renders `CodeBlock` with the same grammar as the playground’s `CodeField`. The static view has no toolbar, so it works before JavaScript loads. Keep lines short enough to read in the example column.

## Emphasis and notes

The reader renders each text column with `Prose` at build time. Use ordinary bold for key terms, `<strong data-emphasis="underline">` for an instruction and `<strong data-emphasis="danger">` for a destructive consequence. In type guides, wrap expected values in `<mark>` inside the practice hint. These map to the three `Highlight` variants.

Use `<blockquote cite="..." data-source="...">` for a sourced quotation. For a standalone note, use `<aside data-note="warning" title="..."><p>...</p></aside>` or a Markdown quote starting with `[!NOTE]`, `[!TIP]`, `[!IMPORTANT]`, `[!WARNING]` or `[!CAUTION]`. These render as `Callout`. Keep warnings visible. Only optional material such as the REST request snippet should collapse. Use `Alert` for feedback after a user action.

For a runnable type example, put a fenced block with the info string `sql run Read a departure in UTC` under the type's level-two heading. Put one read-only scalar query in the block and wrap the expected result in `<mark>` in the preceding paragraph. The reader test runs each query, checks the result against that text and watches for unexpected sample downloads. Use ordinary SQL fences and explicit setup instructions for examples that write data or require a server.

## Types and functions

The docs name every column type and SQL function in the engine. [A quick check](../tests/contracts/docs-coverage.test.mjs) reads the names from the parser and fails when one is missing.

- **New type:** add a level-two heading to its page in [legacy/types/](legacy/types/). Add other accepted names to [type-names.mjs](../packages/docs-site/type-names.mjs).
- **New function:** add a call, a short description and its result to [functions.mjs](../packages/docs-site/functions.mjs). The reader test runs the call and compares the result.

## Flight directory

The documentation sample opens a browser-owned RedDB file with the full flight network. The itinerary and graph guides read directed edges from the local `flight_network` graph. It covers municipalities recorded for small, medium and large airports and seaplane bases in the EU, NA and SA continent groups. The city key combines the municipality and subdivision. The five original city keys remain valid in saved queries. Airport codes come from OurAirports and the capital flag matches nearby capital names in Natural Earth. Both sources are public domain. [OurAirports data dictionary](https://ourairports.com/help/data-dictionary.html) · [Natural Earth populated places](https://www.naturalearthdata.com/downloads/10m-cultural-vectors/10m-populated-places/)

To regenerate the checked-in directory from its pinned sources, run `python packages/browser-example/scripts/flight-catalog.py`. During the build, the workspace Browser build writes a compressed native database image. The Data Explorer asks before downloading and restoring the sample into OPFS. After reload it reconnects to the local file. Deleting a database clears its queries from the current tab, and deleting the last file clears the session history. Existing documentation files import missing records in resumable transactions. The explorer reads collection models from `red.collections`. Countries use the `country_names` key–value collection and arrival guides use the `airport_guides` document collection. Opening an older sample copies its current rows into these collections once, including local edits. The four hubs connect the regions. The types guide uses Lisbon for table lookups, JSON arrival guides and graph traversal. Orlando, São Paulo, Rio de Janeiro and London share three itinerary presets and four airport document lookups. The eight fictional passenger guides are versioned so existing files receive only new examples and retain local edits and deletions. Route edges store fares in euro cents and durations in minutes.

### Local REST lab

Open [Local REST API](pages/rest-lab.html) over HTTPS or localhost and click **Publish locally**. Send the POST example, then run the SQL example to see the same note. This lab creates a small local file on demand without downloading the flight sample. The playground's **REST** tab uses its open file. Finish any SQL transaction before using REST.

The service worker routes `fetch('/rest/v1/notes')` back to the requesting tab. Reloading unpublishes the table and keeps committed rows. No HTTP server or public endpoint is created.

### Flight fare lab

The [flight fare lab](pages/flight-fares.html) stores GIG–LHR quotes in the native `fare_ticks` time series. It migrates the saved rows from `flight_prices` or the older `flight_fare_quotes` once, preserving euro cents and converting UTC milliseconds to nanoseconds. The local GET reads the selected file and keeps successful responses in its native Blob Cache for 30 seconds.

The airport map reads `GEOPOINT` values from `flight_airport_points`. Its eight example markers can be changed by editing the query. Selecting a marker or a price reads that record again from the current database. The offline land layer uses the polygons from [Natural Earth 1:110m land, v5.1.2](https://github.com/nvkelso/natural-earth-vector/blob/v5.1.2/geojson/ne_110m_land.geojson), rounded to two decimal places for display.

The fare chart queries its local native time series and computes the three-quote moving average using the RedDB SQL window aggregate.

## Consent

The landing site and docs use a vendored Svelte component and consent store. To update both vendored files and their receipt, run `node scripts/docs/vendor-docs-consent.mjs <source-checkout> <full-commit-sha>`. Make component and persistence changes upstream. The docs configure analytics-only consent and load their GTM container after opt-in.

## Preview

Install the [Browser build prerequisites](../packages/browser/README.md#build-and-verify). From the repository root, build the browser tools and serve the assembled site locally.

```sh
pnpm install --frozen-lockfile --ignore-scripts --filter @reddb-io/docs-site --filter @reddb-io/browser-example...
rustup target add wasm32-unknown-unknown
pnpm --filter @reddb-io/browser build
pnpm --filter @reddb-io/browser-example build
node packages/docs-site/build.mjs
python -m http.server 8000 --bind 127.0.0.1 --directory dist/docs
```

Open `http://127.0.0.1:8000/`. Each stable [release](../.github/workflows/release.yml) builds the playground from the tested npm tarball and checks the site in Chromium and Firefox. The [Pages workflow](../.github/workflows/docs.yml) deploys the verified site archive from `main`. To retry that deployment, dispatch it on `main` with `release_tag` set to the latest stable tag. Leave the tag blank for a documentation-only rebuild. On a topic branch, the workflow only builds and tests the site.

## Section search

Click **Search docs** or press **Ctrl+K**, **Cmd+K** or **/**. The design system's CommandPalette shows common destinations before you type. Use the arrow keys to change the selection, Enter to open it or Escape to close search. **Open SQL editor** keeps the current article and opens the bottom Developer Console. From the landing page it opens the editor in the Lab.

Keep runnable examples in the article, SQL and local file controls in the Developer Console, and data exploration in the right drawer. The standalone SDK demo runs locally. The published `/browser/` directory hosts shared assets and redirects old bookmarks to the Lab editor.

Opening the palette starts a dedicated worker. A small Rust WebAssembly module ranks keywords immediately after the index loads. Once the model is ready, multiword queries with a keyword match also search section vectors by cosine similarity. Weighted reciprocal rank fusion favors literal terms, and exact section titles take priority. All of this runs in the browser. The search worker sends no query text to a provider and never opens the playground database.

The site builder uses the same WebAssembly encoder to embed rendered sections, including the landing page and labs. It writes a manifest and three content-addressed files under `search/`. The worker checks their digests and caches them independently. Updating an article only invalidates the index. If the model is unavailable, keyword search keeps working. If the worker cannot start or finds nothing, the palette tries Pagefind, then uses `search-headings.json` for typo-tolerant navigation. WebMCP still uses Pagefind on the published guide, reference, types, algorithms, engine and deployment pages.

This trial is confined to the docs. The [model notice and Apache license](../packages/docs-site/search/LICENSE.txt) ship with the packed data and at `search/LICENSE.txt`. Normal builds are independent of the model host. To reproduce the pinned bundle, run `node packages/docs-site/search/pack-model.mjs`. To change models, review the new redistribution terms, update the pinned sources, layout and checksum in `packages/docs-site/search/`, and rebuild the index. To turn off the trial, set `REDDB_DOCS_SEARCH=pagefind` locally or as a repository variable and rebuild the site.

### WebMCP tools

On HTTPS or localhost, browsers with WebMCP enabled can discover the following tools from the open documentation tab.

| Tool | Inputs | Result |
| --- | --- | --- |
| `search_reddb_docs` | `query` (1–256 characters) | Up to five matching headings, section IDs and source URLs from this build's Pagefind index. |
| `read_reddb_section` | `section` from a search hit | The indexed section text, its source URL and a lab link when the section provides one. Search again after a new build if an ID expires. |
| `run_reddb_route_lab` | On the route selection page, choose `algorithm`, `source`, `targets` and the `direct` fare in euro cents. | Submits the same form as the reader, opens the drawer and returns SQL, native edge columns and rows, and the console's timing phases. Each run uses a fresh in-memory graph. |

To try it, enable WebMCP testing in a compatible Chromium browser and open the docs. Ask your browser agent to find the signature of `directed_path_edges`, follow the linked lab and compare BFS with Dijkstra for LIS to either Rome airport at 16,000 cents. The reader and lab also work in browsers without WebMCP. [Chrome's WebMCP guide](https://developer.chrome.com/docs/ai/webmcp)

### Enable hosted DocSearch on docs.reddb.io

1. Publish the documentation and apply through the [Algolia DocSearch program](https://docsearch.algolia.com/docs/who-can-apply/). Verify ownership of the domain within seven days of approval.
2. Create a dedicated documentation index. In the crawler created by onboarding, use the section URLs below as start URLs, set `renderJavaScript: false`, and replace the default discovery patterns and actions with the scope below. Keep the index name assigned by Algolia and the dashboard's index settings.

```js
const startUrls = ['https://docs.reddb.io/types/', 'https://docs.reddb.io/algorithms/', 'https://docs.reddb.io/reference/', 'https://docs.reddb.io/engine/', 'https://docs.reddb.io/deployment/', 'https://docs.reddb.io/guide/getting-started/']
const discoveryPatterns = startUrls.map(url => url.replace('/guide/getting-started/', '/guide/') + '**')
const actions = [{
  indexName: 'YOUR_ASSIGNED_INDEX',
  pathsToMatch: discoveryPatterns,
  recordExtractor: ({ $, helpers }) => {
    $('.reference-list, .companion, .example > div').remove()
    return helpers.docsearch({
      recordProps: {
        lvl0: { selectors: '.breadcrumb span:last-child', defaultValue: 'Documentation' },
        lvl1: 'article h1', lvl2: 'article h2', lvl3: 'article h3',
        lvl4: 'article h4', lvl5: 'article h5', lvl6: 'article h6',
        content: 'article p, article li, article td, article pre',
      },
      indexHeadings: true, aggregateContent: true, recordVersion: 'v3',
    })
  },
}]
```

3. Run the crawler. In the dashboard, check that a query for `GeoPoint` returns `/types/geo/#geopoint` and that the PostgreSQL connection guide appears for `pgx`.
4. Set the GitHub Actions repository variables `DOCSEARCH_APP_ID`, `DOCSEARCH_SEARCH_KEY` (a public, search-only key restricted to this index) and `DOCSEARCH_INDEX`. Run the documentation deployment. On the production hostname the navbar loads the pinned keyword-only DocSearch widget, which includes the required Algolia attribution. Previews continue to search their own build.
