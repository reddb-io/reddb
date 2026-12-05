# RedDB documentation

Edit the landing page and reader content in [pages/](pages/). The [site builder](../packages/docs-site/build.mjs) combines the templates with selected type and algorithm references from [legacy/](legacy/). The archive also supplies the contract matrices and the public `/llms.txt` reference.

The [site assets](site/vendor/design-system/) and [native UI components](../packages/browser-example/vendor/docs-ds/) have receipts for the pinned RedDB Design System release. The landing uses spacious density. Reader pages use comfortable density and the developer console and data explorer use tiny density.

## Flight directory

The documentation sample opens a browser-owned RedDB file with the full flight network. The itinerary and graph guides query the same local tables. It covers municipalities recorded for small, medium and large airports and seaplane bases in the EU, NA and SA continent groups. The city key combines the municipality and subdivision. The five original city keys remain valid in saved queries. Airport codes come from OurAirports and the capital flag matches nearby capital names in Natural Earth. Both sources are public domain. [OurAirports data dictionary](https://ourairports.com/help/data-dictionary.html) · [Natural Earth populated places](https://www.naturalearthdata.com/downloads/10m-cultural-vectors/10m-populated-places/)

To regenerate the checked-in directory from its pinned sources, run `python packages/browser-example/scripts/flight-catalog.py`. During the build, the pinned browser Wasm writes a compressed native database image. On first use the browser restores it into OPFS. Existing documentation files import missing records in two resumable transactions. Browse countries, cities, airports, coordinates and directed connections from the local tables. The four hubs connect the regions. The types guide uses Lisbon for table lookups, JSON arrival guides and graph traversal. Orlando, São Paulo, Rio de Janeiro and London share three itinerary presets and four airport document lookups. The eight fictional passenger guides are versioned so existing files receive only new examples and retain local edits and deletions. Fares are in euro cents and durations are in minutes.

## Preview

From the repository root, build the browser tools and serve the assembled site locally.

```sh
pnpm install --frozen-lockfile --ignore-scripts --filter @reddb-io/docs-site --filter @reddb-io/browser-example...
pnpm --filter @reddb-io/browser-example build
node packages/docs-site/build.mjs
python -m http.server 8000 --bind 127.0.0.1 --directory dist/docs
```

Open `http://127.0.0.1:8000/`. The [manual Pages workflow](../.github/workflows/docs.yml) tests the assembled pages and their Wasm examples before deployment.

## Section search

Pagefind builds one record per published heading under `types/` and `algorithms/`. Every build includes the static index, so local previews and GitHub Pages work without a search account. Article navigation, the playground and the archive are outside the index.

### Enable hosted DocSearch on docs.reddb.io

1. Publish the documentation and apply through the [Algolia DocSearch program](https://docsearch.algolia.com/docs/who-can-apply/). Verify ownership of the domain within seven days of approval.
2. Create a dedicated documentation index. In the crawler created by onboarding, use the two section URLs as start URLs, set `renderJavaScript: false`, and replace the default discovery patterns and actions with the scope below. Keep the index name assigned by Algolia and the dashboard's index settings.

```js
const startUrls = ['https://docs.reddb.io/types/', 'https://docs.reddb.io/algorithms/']
const discoveryPatterns = startUrls.map(url => url + '**')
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

3. Run the crawler. In the dashboard, check that a query for `GeoPoint` returns `/types/geo/#geopoint` and that only the two public path prefixes have records.
4. Set the GitHub Actions repository variables `DOCSEARCH_APP_ID`, `DOCSEARCH_SEARCH_KEY` (a public, search-only key restricted to this index) and `DOCSEARCH_INDEX`. Run the documentation deployment. On the production hostname the navbar loads the pinned keyword-only DocSearch widget, which includes the required Algolia attribution. Previews continue to search their own build.
