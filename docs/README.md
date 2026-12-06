# RedDB documentation

Edit the landing page and reader content in [pages/](pages/). The [site builder](../packages/docs-site/build.mjs) combines the templates with selected type and algorithm references from [legacy/](legacy/). The archive also supplies the contract matrices and the public `/llms.txt` reference.

The [site assets](site/vendor/design-system/) and [native UI components](../packages/browser-example/vendor/docs-ds/) have receipts for the pinned RedDB Design System release. The landing uses spacious density. Reader pages use comfortable density and the developer console and data explorer use tiny density.

## Flight directory

The documentation sample opens a browser-owned RedDB file with the full flight network. The itinerary and graph guides query the same local tables. It covers municipalities recorded for small, medium and large airports and seaplane bases in the EU, NA and SA continent groups. The city key combines the municipality and subdivision. The five original city keys remain valid in saved queries. Airport codes come from OurAirports and the capital flag matches nearby capital names in Natural Earth. Both sources are public domain. [OurAirports data dictionary](https://ourairports.com/help/data-dictionary.html) · [Natural Earth populated places](https://www.naturalearthdata.com/downloads/10m-cultural-vectors/10m-populated-places/)

To regenerate the checked-in directory from its pinned sources, run `python packages/browser-example/scripts/flight-catalog.py`. During the build, the pinned browser Wasm writes a compressed native database image. The Data Explorer asks before downloading and restoring the sample into OPFS. After reload it reconnects to the local file. Deleting a database clears its queries from the current tab, and deleting the last file clears the session history. Existing documentation files import missing records in resumable transactions. Browse countries, cities, airports, coordinates and directed connections from the local tables. The four hubs connect the regions. The types guide uses Lisbon for table lookups, JSON arrival guides and graph traversal. Orlando, São Paulo, Rio de Janeiro and London share three itinerary presets and four airport document lookups. The eight fictional passenger guides are versioned so existing files receive only new examples and retain local edits and deletions. Route edges store fares in euro cents and durations in minutes.

### Flight fare lab

The [flight fare lab](pages/flight-fares.html) stores its seven fictional GIG–LHR quotes as `MONEY` in `flight_prices`. Existing samples copy their saved quotes from `flight_fare_quotes` once. The local GET still returns euro cents and caches successful responses for 30 seconds per open database. The server examples use native time-series collections, REST publications and Blob Cache.

The airport map reads `GEOPOINT` values from `flight_airport_points`. Its eight example markers can be changed by editing the query. Selecting a marker or a price reads that record again from the current database. The offline land layer uses the polygons from [Natural Earth 1:110m land, v5.1.2](https://github.com/nvkelso/natural-earth-vector/blob/v5.1.2/geojson/ne_110m_land.geojson), rounded to two decimal places for display.

The browser fits a trailing three-quote baseline with RedDB’s Rust `AvgAggregator`. The small, checked-in [Wasm module](../packages/browser-example/src/fare-stats.wasm) exports only `mean_of_three`. To rebuild it after changing the [Rust adapter](../crates/reddb-engine/examples/docs_fare_stats.rs) or the aggregate, run these commands from the repository root with Clang, Rust 1.95 and the Binaryen 123 command-line tools.

```sh
rustup target add --toolchain 1.95.0 wasm32-unknown-unknown
CARGO_PROFILE_RELEASE_LTO=fat CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 \
  RUSTFLAGS="--remap-path-prefix=$HOME=/build" \
  cargo +1.95.0 build --locked --release --target wasm32-unknown-unknown \
    --no-default-features -p reddb-io-engine --example docs_fare_stats
out="${CARGO_TARGET_DIR:-target}/wasm32-unknown-unknown/release/examples"
echo '[{"name":"avg","export":"mean_of_three","root":true}]' > "$out/fare-exports.json"
wasm-metadce "$out/docs_fare_stats.wasm" --all-features --graph-file "$out/fare-exports.json" -o "$out/fare-slim.wasm"
wasm-opt "$out/fare-slim.wasm" -Oz --strip-debug --strip-producers -S -o "$out/fare.wat"
wasm-as "$out/fare.wat" -o packages/browser-example/src/fare-stats.wasm
```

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

Pagefind builds one record per published heading under `types/`, `algorithms/` and `getting-started/postgresql/`. Every build includes the static index, so local previews and GitHub Pages work without a search account. Article navigation, the playground and the archive are outside the index.

### Enable hosted DocSearch on docs.reddb.io

1. Publish the documentation and apply through the [Algolia DocSearch program](https://docsearch.algolia.com/docs/who-can-apply/). Verify ownership of the domain within seven days of approval.
2. Create a dedicated documentation index. In the crawler created by onboarding, use the three section URLs as start URLs, set `renderJavaScript: false`, and replace the default discovery patterns and actions with the scope below. Keep the index name assigned by Algolia and the dashboard's index settings.

```js
const startUrls = ['https://docs.reddb.io/types/', 'https://docs.reddb.io/algorithms/', 'https://docs.reddb.io/getting-started/postgresql/']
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

3. Run the crawler. In the dashboard, check that a query for `GeoPoint` returns `/types/geo/#geopoint` and that the PostgreSQL connection guide appears for `pgx`.
4. Set the GitHub Actions repository variables `DOCSEARCH_APP_ID`, `DOCSEARCH_SEARCH_KEY` (a public, search-only key restricted to this index) and `DOCSEARCH_INDEX`. Run the documentation deployment. On the production hostname the navbar loads the pinned keyword-only DocSearch widget, which includes the required Algolia attribution. Previews continue to search their own build.
