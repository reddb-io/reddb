# Data Kit

## Linked dashboards

Use one `VizSyncGroup` per compatible domain. A workload chart and its
engine filter can share category ids. Give shards a separate group. Keep
sample indices separate from epoch timestamps. A nested group scopes its
children independently, even in expanded views.

```ts
import { createVizSyncStore, setVizCategory } from "@reddb-io/design-system/data/core";

const engines = createVizSyncStore();
setVizCategory(engines, "sql"); // Apply a toolbar / topology choice.
engines.toggleCategory("sql"); // Activate the selected category again to clear it.
setVizCategory(engines, null);  // Clear only this filter, keeping zoom and pins.
```

Pass `engines` as the group's `store` and derive the applied query from
`selectedCategory`. Omit `selected` on linked pie and donut charts. Providing
it explicitly gives the caller control, including `null` for the total.
Keep the breakdown on the regional total when filtering by engine. The
selected slice already represents the engine's contribution.

Time series exchange a pinned instant. `compareSeriesAtPin` looks up both
readings in the receiving series and returns `null` if a sample is absent.
Use `resetAll()` to clear the group's transient state and restore its initial
scale. Show scale controls only when the chart applies the transformation
to data, bounds and annotations. Identify the baseline and keep raw units
in exported tables.

On a linked timeline, drag horizontally at least 14 logical pixels to zoom.
A shorter gesture activates the nearest sample and can pin its instant.
Enter and Space activate the focused sample even without a selection callback.
A direct focus move between linked web timelines keeps the inspected instant.
The readout and slider announce the difference from A in each series' own units.
A zero baseline has no percentage. Missing readings and pins outside the current
window suppress the difference. Clearing zoom restores an offscreen pin.
Dragging never calls the sample selection callback. Escape cancels an
unfinished brush. In the web adapters, pointer cancellation and leaving the
plot also discard the unfinished gesture.

Use the same inclusive time bounds for table rows and KPIs. Filter on
timestamps before grouping, sorting or paging. A measured zero contributes
to totals. No readings leave the total unset.

```ts
import { inTimeRange, summarizeDashboard } from "@reddb-io/design-system/data/core";

const { selectedCategory, brushRange } = store.getSnapshot();
const visible = rows.filter(row =>
  (selectedCategory === null || row.region === selectedCategory) &&
  inTimeRange(row.ms, brushRange));
const volume = summarizeDashboard(visible, row => row.ms, row => row.requests);
// volume.groups supplies the timestamped rows. volume.total supplies the KPI.
```

For GPUI timelines, create an `Entity<VizSyncStore>` in the parent view.
Observe it with `cx.observe` and pass it to `VizSyncGroup::linked` and to
each `TimeSeries::linked`. Give every chart a distinct element id. Read
`store.read(cx).snapshot()` to derive the view and dispatch `VizSyncAction`
from external filters. The group can clear zoom, category or pin independently.
See [the native traffic example](../../native/gpui/examples/linked_series.rs).
The [Showcase example](../../apps/showcase/src/routes/examples/linked-series/) uses
the same samples in React and Svelte. Set `rowKey="ms"` and bind `inspectedRow` to
the shared `hoverX`. Forward `onInspectedRowChange` (React) or
`oninspectedrowchange` (Svelte) to `store.setHoverX(key, "traffic-table")` for
numeric keys, including zero. The callback reports a row key on pointer entry
or keyboard focus and `null` on exit or removal. Pass the same source on exit
so a newer chart cursor survives. Use `selectedRow` separately for the pinned
timestamp. Compute the metrics over the filtered interval before paging.

For a standalone categorical composition in GPUI, keep a `VizSyncState` in the owning view. Pass it to
`DonutChart::linked` or `PieChart::linked` with a stable category key per
slice. Apply the callback's absolute selection via `set_category`, then
notify the view. Use `VizPinnedPoint::compare_in_series` with a local
sample lookup and `VizScaleMode::transform` for the same scale math.

## TerminalSession

Import `TerminalSession` and its adapter types from
`@reddb-io/design-system/data/TerminalSession`. Supply `label`, a browser-only
`engine(container, options)` factory and an optional plain-text `transcript`.
The factory dynamically imports your engine and its CSS and returns `write`,
`clear`, `focus`, `fit`, `update` and `dispose`. It must release partial work on
`options.signal` abort or factory failure; late resolved instances are disposed by
the component. `dispose` must be idempotent. Adapters provide their own accessible
input using `options.label` and must not focus it automatically.

`onsessionchange` receives the mounted handle, then `null` when it is replaced or
disposed. Send transport output to `handle.write`; forward `oninteraction` data
bytes and resize dimensions to your own transport. Connection, credentials, PTY,
command history, output buffering and reconnect policy belong to the application.
`readOnly` suppresses forwarding and updates the adapter. The component passes
computed DS typography and palette through `update`, calls `fit` as its container
or Density changes, retains the snapshot and offers retry on engine load failure.
`rows` reserves Density control-height multiples, not terminal cell rows. No engine
package, engine stylesheet or network connection is included by the Kit.

Lines and sparklines use smooth monotone curves by default; `curve="linear"`
retains straight segments. TimeSeries and MetricChart also accept
`variant="stacked-area"`: named contributions stack around zero, incomplete
timestamps remain gaps, and legend visibility recomputes the visible stack.
Summary and detail preserve the same curve, data and visible series. Value-axis
gutters are compact; legend toggles use filled/hollow markers without underlines.

The Data Kit is the Application Kit child for data-dense contracts. A consumer
that routes `data` also receives `app` and `base` through Kit inheritance.

Components are imported through individual subpaths:

```ts
import DataTable, {
  applyChanges,
  type TableChange,
  type TableColumn,
} from "@reddb-io/design-system/data/DataTable";
```

There is intentionally no Data barrel. Optional engines belong only to the
component modules that use them, while CSS files are the Kit's only declared
side effects.

| Subpath                                              | Optional peers it needs                                                                 |
| ---------------------------------------------------- | --------------------------------------------------------------------------------------- |
| `TimeSeries`, `Sparkline`, `MetricChart`                | `layerchart`, `d3-shape`                                                                |
| `Histogram`, `Heatmap`                                | `layerchart`                                                                            |
| `Graph`                                              | `graphology`, `@aflsolutions/graphology-communities-leiden`; `sigma` for the canvas engine |
| `KpiCard`, `BreakdownBar`, `Table`, `TreeView`, `JsonTree`, `XmlTree`, `DocumentViewer`, `HexViewer`, `Diff`, `CodeField` | none                                           |

## Sparkline presentations

Sparkline defaults to a line. Set `variant="area"` for a fill to zero or
`variant="bar"` for one vertical column per observation. Area and column
scales include zero; negative columns diverge below it. Line and area respect
`curve="smooth" | "linear"`. All presentations keep the same lazy engine,
Series Roles, accessible label and Density-relative height.

```svelte
<Sparkline values={history} variant="area" label="Request history" />
<Sparkline values={history} variant="bar" label="Jobs per interval" />
```

## Charts and KPI cards

`TimeSeries`, `Histogram`, `Sparkline`, and `Heatmap` are LayerChart v2 SVG
compositions. Each accepts explicit `width` and `height` values for deterministic
SSR/prerender output, and each maps LayerChart's color variables to the active
DS Theme and Color Scheme tokens. Importing one of these chart subpaths requires
the optional `layerchart` peer. `TimeSeries`, `Sparkline` and `MetricChart`
also require `d3-shape` for interpolation; install both with
`pnpm add layerchart d3-shape`. These peers load only with their chart engines.

```ts
import TimeSeries from "@reddb-io/design-system/data/TimeSeries";
import Histogram, { histogramBins } from "@reddb-io/design-system/data/Histogram";
```

`KpiCard` is DS-owned and has no chart-engine import. Its optional `sparkline`
snippet is caller-supplied, so a consumer importing only the card does not ship
LayerChart; a consumer that wants a trend can explicitly compose the `Sparkline`
subpath inside it.

### Comparable time series

`TimeSeries` also accepts named datasets, each `{ id, label, data, series? }`.
The same value and time axes serve every dataset; choose explicit Series Roles
when a metric must retain its colour across views. Named datasets show a legend
and shared sample readout by default (`interactive={false}` opts out).

Legend buttons toggle visibility by stable id without changing the shared ranges.
Move the pointer, tap, or focus the chart and use Arrow keys, Home and End to
inspect actual timestamps. The readout reports missing samples explicitly.
`formatX` formats the time axis and readout. `valueDomain={[0, 100]}` fixes
percentage comparisons to their full capacity; explicit bounds remain exact
and area bounds must contain zero. The engine stays lazy and the legend
and reserved plot height are present before it loads.

`variant="bar"` draws stacked temporal columns, with positive and negative
contributions stacked separately around zero. Missing samples stay absent.
`presentation="minimal"` removes axes, grid and their gutters. `size="sm" |
"md" | "lg"` reserves three/six/ten Density control rows, shared with
Histogram; an explicit `height` wins. Existing defaults stay unchanged.
`bind:hiddenSeries` shares hidden dataset ids with another view; legend actions
also report `onhiddenserieschange`.

## MetricChart and BreakdownBar

MetricChart composes TimeSeries, Dialog and Table around named `data` and a
visible `label`. The default summary includes a minimal stacked plot, a
headline and series totals. Expand opens axes, sample exploration and sortable
minimum/maximum/average/total statistics over the same observed samples. Missing
measurements read as unavailable. Series ids, colours and visibility survive
the transition and period refreshes. Set `presentation="full"` for an ordinary
chart card, and `detailHref` for a native application-owned Explore link.

`aggregate="total"` suits counter samples. `average` weights observed samples;
`last` sums the last observed value of each series. The headline is independent
of visibility. The application owns which aggregation makes sense. `format`
applies to every numerical reading. Optional `expandIcon` takes a consumer
glyph through Base Icon; otherwise the action visibly says Expand.

```svelte
<MetricChart label="Spend" data={costSeries} format={money} />
<MetricChart label="Requests" data={requestSeries} presentation="full" size="md" detailHref="/usage/requests" />
```

BreakdownBar takes `items` (`id`, `label`, non-negative `value`, optional
`series`). Exact proportions retain all groups; zeroes never get fabricated
width. Its labelled controls remain large enough to choose tiny contributions.
Bind `selected`, or handle `onselectedchange`, to filter an application-owned
table or detail view. Selection never changes the denominator or group widths.
Use explicit Series Roles to keep group identity across related charts.

KpiCard keeps its optional caller-imported Sparkline seam and its zero chart
engine boundary. The compact layout aligns title/value with the trend and
puts signed delta, direction arrow and visible comparison context below them.
`description` adds visible context; without it a delta shows `deltaLabel`.
Neutral cards use the raised surface without a default shadow, and polarity
continues to determine whether a delta means improvement or regression.

## DataTable

`DataTable` (formerly `Table`) accepts caller-owned `rows` and a column model. Sorting, per-column
filters, pagination, fixed-row virtualization, column visibility, and roving
keyboard cell focus are local view state. Set `editable` to opt into the
columns marked `editable: true`; each edit stages an immutable `TableChange[]`
through `onchangeschange` (Svelte) or `onChangesChange` (React). The component never commits data or creates a store — the
consumer can inspect, discard, or materialize the change-set with
`applyChanges`.

The named helpers exported beside the component are pure and have no render or
DOM dependency: `sortRows`, `filterRows`, `paginateRows`, `virtualWindow`,
`stageChange`, `valueWithChanges`, and `applyChanges`.

Pass `striped` for alternating body rows. With a full collection, `pageSize` limits the
display after filtering and sorting. With a server, pass its current `rows`, filtered
`totalRows`, and a stable `rowKey`. The table displays the supplied order. Every navigation,
sort or filter action emits one complete `TableQuery` through `onQueryChange` (React) or
`onquerychange` (Svelte). Sorting and filtering request page one.

Use local column keys for the optional `sortableFields`, `filterableFields` and `columnOrder`
arrays. A supplied capability list replaces its per-column flags. An empty list disables all
controls for that capability. Listed columns appear first, followed by unlisted columns in
declaration order. Unknown and repeated order keys are ignored.

For example, `columnOrder={["customerName", "createdAt"]}` displays the customer first.
With `sortableFields={["customerName", "createdAt"]}`, `filterableFields={["customerName"]}`
and `defaultSort={{ key: "createdAt", direction: "descending" }}`, the grid opens newest first
and the user can subsequently sort by either heading. In server mode, supply the first page
in that order. Subsequent query events use the configured API field. For externally controlled
ordering use `sort` and handle changes in the application.

A column such as `{ key: "customerName", header: "Cliente", sortable: true, sortField:
"customer_name", filterable: true, filterField: "customer_search" }` reads the display
value from `customerName`. The two optional server fields default to `key`.
The app maps query parameters to its endpoint, fetches the initial page, and applies
only the latest response. For an offset-based endpoint, for example:

```ts
function customerParams(query: TableQuery) {
  const params = new URLSearchParams({
    offset: String((query.page - 1) * query.pageSize),
    limit: String(query.pageSize),
  });
  if (query.sort) {
    params.set("order_by", query.sort.key);
    params.set("direction", query.sort.direction === "ascending" ? "asc" : "desc");
  }
  for (const [field, value] of Object.entries(query.filters)) {
    if (value) params.set(`filter[${field}]`, value);
  }
  return params;
}
```

## TreeView

`TreeView` renders a labelled WAI-ARIA tree with roving focus, arrow-key
navigation, Home/End, and accumulating typeahead across visible nodes. Expansion
and selection can be local or caller-controlled through `expanded` / `onexpandedchange`
and `selected` / `onselectedchange`.

Pass `onRename` to expose the rename action (also available with `F2`). Pass
`onReorder` to expose drag-and-drop reordering. Both callbacks report proposed
changes without mutating the caller's nodes; `renamable` and `reorderable` can be
booleans or per-node predicates.

The component subpath also exports the pure generic path builder:

```ts
import TreeView, {
  buildPathTree,
  type TreeNode,
  type TreeReorder,
} from "@reddb-io/design-system/data/TreeView";

const nodes = buildPathTree({
  "src/index.ts": { bytes: 120 },
  "src/components/Button.svelte": { bytes: 840 },
});
```

`buildPathTree` splits record keys on `/` (or an explicitly supplied separator),
creates missing ancestors, naturally sorts every sibling set, and retains each
generic value on the node for its complete input path.

## JsonTree and XmlTree

`JsonTree` and `XmlTree` are read-only inspectors over the `TreeView`
interaction contract — same roving focus, keyboard navigation, and controlled
`expanded` / `onexpandedchange` and `selected` — with rename and reorder turned off.
`JsonTree` takes any JSON-compatible `value`; `XmlTree` takes XML source as a
string and parses it without a parser dependency, throwing a `SyntaxError` for
input that is not well formed or does not have exactly one root element.

Every node id is its dotted path (`items.0.name`; a scalar root is `$`), and
`onselectedchange` receives that path when a node is selected. `buildJsonTree`,
`buildXmlTree`, and `dottedPath` are exported beside each component.

## DocumentViewer

`DocumentViewer` is master-detail browsing over caller-owned `documents`
(plain records). The list side has a search filter over titles, subtitles, and
every field; the detail side switches between `body`, `fields`, and `raw`
modes. Each part is read from the first conventional field that holds text:
the title from `title`/`name`/`label`/`subject` (else `Document N`), the id
from `id`/`_id`/`key` (else the index), the subtitle from
`subtitle`/`description`/`summary` (else a preview of the body), and the body
from `body`/`content`/`text`/`markdown` (else pretty JSON).

Selection and mode are local by default and controllable through `selected` /
`onselect` (an index or an extracted id; `null` selects nothing) and `mode` /
`onmodechange`. The pure extraction helpers are exported beside it:
`extractDocumentSummary`, `filterDocuments`, `documentBody`, `documentFields`,
`documentRaw`, and `formatDocumentValue`.

## HexViewer

`HexViewer` renders bytes as an offset / hex / ASCII table with fixed-width
columns. `value` is an `ArrayBuffer`, a `Uint8Array`, or an array of integers
from 0 to 255; `bytesPerRow` defaults to 16. Offsets are at least eight hex
digits, and bytes outside printable ASCII show as `.`. The pure `hexBytes` and
`formatHex` helpers are exported beside it and throw a `RangeError` on
out-of-range bytes or a non-positive `bytesPerRow`.

## RecordDiff

`RecordDiff` (formerly `Diff`) computes the comparison itself, unlike the Application Kit's `Diff`,
which renders rows the caller already computed. Pass `before` and `after`:

- `mode="fields"` (default) flattens both values to dotted leaf paths and
  reports each path as added, removed, changed, or unchanged.
- `mode="lines"` compares the two strings line by line with LCS alignment,
  pairing adjacent removal and addition blocks as changes.

A polite live summary counts each kind above the entries. Every entry carries a
visible `+`, `−`, or `~` marker and an announced kind, so the Theme's success,
danger, and warning feedback roles are never the only cue. `showUnchanged`
(default `true`) hides unchanged entries when set to `false`. `diffFields`,
`diffLines`, and `formatDiffValue` are exported beside it.

```ts
import RecordDiff, { diffFields } from "@reddb-io/design-system/data/RecordDiff";
```

## CodeField

`CodeField` is a labelled text control — a single-line input, or with `gutter`
a line-numbered textarea of `rows` rows — whose value is mirrored by a token
highlight layer. `value` is bindable and `onvaluechange` reports every edit.

`language` highlights the text as it is typed, with the names CodeBlock takes
(`sql`, `json`, `ts`, `shell`…). SQL and JSON are built in; the browser downloads
each other language when a field first needs it, and the text stays editable and
plain until then. Pass `resolved` as well to mark `{{name}}`
variables over the syntax. For anything else, `grammar` is a `CodeFieldGrammar`
with `tokenize` and optional `completionAt` / `complete`, and it wins over
`language`. With neither, the field uses
the exported reference `variableTokenGrammar(resolved)`, which highlights
`{{name}}` tokens as resolved or unresolved against `resolved` (a list, a
`Set`, or a predicate).

When `suggestions` are supplied, the control is a combobox: the grammar's
completion point filters them by prefix, arrow keys move through the listbox,
Enter or Tab inserts the active suggestion, and Escape closes it. `help`,
`required`, `disabled`, `name`, and `placeholder` apply to the native control.
`labelHidden` keeps the label for assistive technology only, for a field whose
name already shows beside it.

```ts
import CodeField, { variableTokenGrammar } from "@reddb-io/design-system/data/CodeField";
```

## Graph

`Graph` renders caller-owned `data` (`nodes` and `edges`, each carrying opaque
`metadata`) as an accessible SVG first. After mount it imports the Sigma canvas
engine lazily and hides the SVG once that engine is ready; `renderer="svg"`
keeps the SVG only, and a failed engine load leaves it in place.

Communities are detected with Leiden unless any node declares `community`, and
`collapsedCommunities` starts named communities as single supernodes. Layout is
a deterministic sparse-stress arrangement seeded by `layoutSeed` (`force` and
`radial` remain as legacy aliases of `layout`). `searchable` adds a node
search; focus is local or controlled through `focusedNode` / `onfocusednodechange`,
and `oninteraction` receives node and edge clicks and keyboard focus with the
caller's metadata intact. Node colours are semantic DS tokens only.

React names these callbacks `onFocusedNodeChange` and `onInteraction`.

The canvas engine's types import Node's `events` module. A consumer that
type-checks its dependencies (`skipLibCheck: false`) and renders Graph needs
`@types/node` or `@types/events`.

Focusing a node plays a short pulse in both renderers; under
`prefers-reduced-motion: reduce` the pulse is skipped and the focused state is
held without animation.

### Minimum-configuration trends

Sparkline fills its container when `width` is omitted; pass a number for a fixed drawing. Its default height follows Density, including its server placeholder. KpiCard can therefore accept a Sparkline snippet without descendant sizing corrections.

## Charts, timing and diagrams

All new visualizations live beside the existing charts, with one import each:

| Component | Purpose | Build/client peers |
| --- | --- | --- |
| `Sankey` | Weighted, acyclic request and outcome flows | `layerchart` |
| `TraceWaterfall` | Request spans, concurrency, retries and selected attributes | `layerchart` |
| `Gantt` | Time intervals, hierarchy, progress and dependency references | `layerchart` |
| `MatrixHeatmap` | Generic row × column intensity; null/missing differs from zero | `layerchart` |
| `Quadrant`, `Scatter` | Two-dimensional observations and optional trend | `layerchart` |
| `Radar` | Explicit axis bounds and incomplete-series gaps | `layerchart` |
| `Treemap` | Hierarchical leaf-weighted area | `layerchart`, `d3-hierarchy` |
| `Waterfall` | Signed contributions, totals and subtotals | `layerchart` |
| `SchemaDiagram`, `EntityRelationship` | Field-aware relationships, constraints, cardinality and grouping | none |
| `Diagram`, `SequenceDiagram` | Declarative flows, architecture and ordered messages | none |
| `ExplodedLayers` | Isometric architectural layers using ordinary SVG | none |

The original `Heatmap` remains a calendar. `MatrixHeatmap` is its generic
matrix counterpart. `Waterfall` is an accumulated-value chart; `TraceWaterfall`
is the temporal APM view.

Every figure has `label`, optional `description`, `detailHref`, a complete
Explore data table and `size="sm" | "md" | "lg"`. Height follows Density;
explicit `width`/`height` override it. Small containers keep plots inside a
keyboard-scrollable region instead of shrinking labels to illegibility.
Radar and Sankey assign Series Roles automatically when omitted; explicit roles
keep application-owned color identities stable when ordering changes.
Selection is `bind:selected` plus `onselectedchange(id)`. `interactive={false}`
removes activation while retaining data and SVG titles. No component fetches
telemetry or infers units, aggregation or production status.

```svelte
<script lang="ts">
  import Sankey, { type SankeyData } from "@reddb-io/design-system/data/Sankey";
  import TraceWaterfall from "@reddb-io/design-system/data/TraceWaterfall";
  let selected = $state("");
  const ms = (v: number) => `${v} ms`;
  const spans = [{ id: "request", label: "POST /query", start: 0, end: 245 }];
  const flow: SankeyData = {
    nodes: [{ id: "api", label: "API" }, { id: "ok", label: "Success" }],
    links: [{ id: "completed", label: "Completed", source: "api", target: "ok", value: 900 }],
  };
</script>
<Sankey data={flow} label="Request outcomes" bind:selected />
<TraceWaterfall data={spans} label="Selected request" formatTime={ms} formatDuration={ms} />
```

Intervals use one caller-defined numeric unit for `start`/`end`. Set
`timeDomain` for fixed comparisons. Gantt and traces share hierarchy collapse,
zoom and position controls; selected attributes and links belong to the
application. Dependency references are drawn without modifying the schedule.

Schemas accept `entities` with fields, constraints, optional indexes/group and
optional `x`/`y` positions; `relations` reference entity and optional field ids.
`fieldLimit` limits the drawing, never the full data table. ER can label kinds
as `entity`, `aggregate` or `join`. The initial layout is deterministic and
read-oriented; these components are not interactive schema editors.

### Static marketing and documentation

New charts render SVG on the server, but importing a Svelte chart in a client
page still ships its runtime. To remove that cost, render it **only in a
server load or build step**, then insert the returned trusted DS markup:

```ts
// +page.server.ts
import Radar from "@reddb-io/design-system/data/Radar";
import { renderStaticVisualization } from "@reddb-io/design-system/data/static";
export function load() {
  return { figure: renderStaticVisualization(Radar, { axes, data, label: "Profiles" }) };
}
```

```svelte
<!-- +page.svelte: no chart import -->
<script lang="ts">let { data } = $props();</script>
{@html data.figure}
```

The output is HTML plus inline SVG using the surrounding DS stylesheet. It is
not a standalone `.svg` file: fonts and CSS variables remain supplied by the
page. Only use this seam with your trusted component output; application text
is escaped by Svelte. The static helper imports no diagram registry. Diagram
components need no chart peers; static charts need their peers only where they
are compiled/rendered, not in browser requests.

Inspect `/examples/request-monitor` and `/examples/static-visualizations` for
full compositions; each component also has an individual `/kit/...` route.

## Lab Harvest: lists, drawing navigation and geography

The labs supply interaction evidence, translated through the canonical DS
contracts. These capabilities introduce no runtime dependency. Import
each through `@reddb-io/design-system/data/<Name>`; there is no Data barrel.

`VirtualList` takes `items`, a stable unique `rowKey`, a visible `label` and a row
snippet. `rowUnits` defaults to two Density control heights; `visibleRows` defaults
to six. Rows have a fixed height, including their content. Only the visible range,
overscan and any focused item remain mounted. Focused rows are retained while
scrolling; a removed focused item returns focus to the region. The region is
keyboard-scrollable, with native content controls and announced total/positions.
It is not a listbox or a variable-height measurement engine. Filtering, ordering,
fetching and selection stay with the application.

```svelte
<VirtualList label="Resources" items={filteredResources} rowKey={item => item.id}>
  {#snippet children(item, index)}
    <div class="flex h-full items-center gap-[var(--reddb-spatial-gap-md)]">
      <span>{index + 1}. {item.name}</span>
      <Button onclick={() => inspect(item.id)}>Inspect</Button>
    </div>
  {/snippet}
</VirtualList>
```

`PanZoomViewport` frames arbitrary caller-owned drawing content of logical
`contentWidth` × `contentHeight`. It fits initially and exposes `bind:view` with
`onviewchange`. Default controls zoom and fit; the `controls` snippet replaces
them. Native children keep their click, focus and input behavior. Arrow keys pan,
plus/minus zoom, Home fits, drag pans, two touches pinch and Control/Command plus
wheel zooms around the pointer. Ordinary wheel input still scrolls the page.
Transform changes are immediate, including under reduced motion. `size` uses the
same Density-relative height scale as the visualization family. Logical coordinates
are drawing data, not control sizing or another appearance axis.

`aspectRatio` optionally follows a drawing's width/height ratio while `size` caps
its height. GeoMap uses a 2:1 viewport so narrow screens keep the world in view
without excess vertical space. It retains the selected point's label first and
omits colliding labels using measured typography; all locations remain in its
textual list and all markers retain their complete accessible names.

`GeoMap` takes WGS84 `points`, optional labelled `routes` between point ids, and
optional application-owned `geography` (GeoJSON Polygon/MultiPolygon features).
It composes PanZoomViewport, uses an equirectangular projection and splits shortest
longitude crossings at the antimeridian. It does not measure real-world distances
or areas. `selected` and `onselectedchange` keep routing and detail application-owned.
An expandable textual list preserves exact locations and route descriptions.

No geographic dataset, tile server, map service or chart engine is imported by
GeoMap. The application supplies its geometry and `attribution`; the Showcase's
public-domain Natural Earth fixture is outside the release inputs. Inspect
`/examples/infrastructure-explorer`, `/kit/virtual-list`, `/kit/pan-zoom-viewport`
and `/kit/geo-map` for complete examples.

## Operational and spatial views

Import each component by its canonical `/data/<Component>` subpath; Sync selects
Svelte or React. No rendering engine is required for the new SVG/HTML surfaces.

- `StateGrid`: categorical entities with stable ids, state text and optional
  controlled selection. Static list semantics are the default.
- `WorkflowDiagram`: directed nodes, named input/output ports, bounded parallel
  channels and optional activity markers. `playing` is opt-in and stops when
  hidden, offscreen or under reduced motion. `focused` requests a camera target;
  `selected` and the inspector remain caller-owned.
- `EventLog`: retain a bounded tail before applying `query`, virtualize rows and
  follow new events only when requested. Navigating history suspends following.
  `onfollowingchange` lets the application reflect pause/resume intent.
- `QueueView`: ordered actual slots, including empty positions; no scheduling,
  inventory mutation or reordering is inferred.
- `MetricStrip`: canonical KpiCards with optional line, area or column sparklines.
- `KeyValueTable`: headers, parameters or variables as aligned one-line name and
  value columns; `sm` is exactly one table row. Read-only rows truncate with the
  whole value in a tooltip; `editable` adds fields, remove and add, `toggleable`
  an enable mark. Edits are reported as the next rows through `onrowschange`
  (`onRowsChange` in React); `rows` is bindable in Svelte.
- `IsometricBlock`, `ObjectStack`, `IsometricScene`: portable solid projected
  geometry. Stack captions retain the exact count and disclose representative
  limits. Nonintersecting scene entities support layer filtering, selection and
  focus. These contracts do not implement physics or arbitrary 3D rendering.
- `SceneViewport`: static accessible children, keyboard pan/zoom, spatial grid,
  focused bounds and an optional caller-supplied `engine` factory. The factory
  receives a host, label, data and AbortSignal and returns update/pause/destroy.
  Late handles are disposed, failures retain static content, and renderer code
  stays outside the default import graph. Renderers are decorative; native
  content and controls retain the accessible state.

`/examples/labs-workflow`, `labs-production`, `labs-inventory` and `labs-requests`
show the same composed behavior in both native flavors, including linked entity
selection, explicit verification/approval, replay, failures and resource transfer.

## Operational state summaries and schedule references

`StatusBreakdown` takes `items: { id, label, count, tone? }[]`. Counts are exact
non-negative integers; segments show their share of the total. Zero states remain
in the textual legend. `interactive` enables native filter buttons;
`selected` / `onselectedchange` are caller-controlled and never change counts.
The component does not infer progress, readiness, or approval from a count.

`Gantt` accepts `markers: { id, label, time, tone? }[]` for deadlines, observations
or other reference times and `windows: { id, label, start, end, intervalId? }[]`
for unavailable periods. All values use the same unit as `data`. An omitted
`intervalId` shades the full plot; a row window disappears when that row is
collapsed. References are clipped visually to the current time domain but retain
exact descriptions in the textual reference list. The component owns no clock,
rescheduling, prediction or lateness inference; the application supplies tones.

Set `showDetails={false}` when a shared App `EntityInspector` owns the selected
item's detail presentation. Use identical stable ids in `StateGrid`, `Gantt` and
inspector entities. Filtering a collection need not clear its inspected entity.
`/examples/operational-planning` demonstrates both native flavors with preview,
apply and reset, independent execution/approval, and keyboard selection. No new
runtime dependency or rendering engine is required by these capabilities.

### Scene labels and following

`SceneViewport` accepts `annotations: { id, x, y, label, description? }[]` in
logical scene coordinates. Labels stay constant-size through zoom, clamp to the
viewport, and omit collisions/off-scene anchors. The selected label has priority;
a focused label remains reachable. Provide a list or inspector for every entity,
including those whose label is omitted from the scene. `selected` and
`onannotationselect` keep inspection caller-owned.

`follow` supplies moving target bounds; `following` and `onfollowingchange`
control camera following independently of inspection. Drag, pinch, wheel zoom,
keyboard navigation, focus reveal and Fit suspend following with reason
`navigate`. Resume is explicit. Missing targets report `unavailable`; reduced
motion disables continuous following and reports `reduced-motion`. One-off
`focus` and manual pan/zoom remain available. No interpolated camera motion or
3D engine is included. `followLabel`, `pauseFollowLabel` and `reducedMotionLabel`
localize the controls. Omit `follow` to retain the original camera-only surface.

The underlying `PanZoomViewport` exposes an unscaled `overlay(view)` projection
and `onnavigate` for compositions that own their own camera UI. Initial fitting
never reports manual navigation. See `/examples/entity-follow` for both flavors.

## Dense mixed charts and candles

`CompositeChart` combines named `line`, `area`, `column` and `candlestick`
layers in one plot. Array order defines layering; an explicit ascending `order`
can place volume behind price. `orientation="horizontal"` turns columns into
horizontal bars and projects lines on the same sample coordinates. Candles
require vertical orientation. Categories cannot be mixed with continuous
numeric/Date coordinates. Line and area paths keep explicit null gaps;
inspection reports only exact observations, never interpolated values.

```svelte
<script lang="ts">
  import CompositeChart from "@reddb-io/design-system/data/CompositeChart";
</script>

<CompositeChart
  label="Requests and latency"
  data={[
    { id: "requests", label: "Requests", kind: "column", data: requestSamples },
    { id: "latency", label: "P95", kind: "line", axis: "secondary", data: latencySamples },
  ]}
  primaryAxis={{ label: "Requests" }}
  secondaryAxis={{ label: "Latency", format: value => `${value.toFixed(0)} ms` }}
/>
```

`Candlestick` is the OHLC specialization: `data` contains
`{ x, open, high, low, close }`, and `overlays` accepts line, area and column
layers. It reserves the series id `candles`. Indicators and trend endpoints
remain application-owned. Rising candles are hollow, falling candles filled,
and unchanged candles crosses, all in a categorical Series Role. Invalid OHLC
bounds and nonfinite values remain unavailable; they are never repaired or
plotted as zero. Duplicate coordinates use the last observation. The domain
includes wicks, not just opening/closing values.

A secondary scale always requires a visible `secondaryAxis.label`. Each axis
owns its format and optional exact domain; areas and columns require a domain
containing zero. Reference levels and sample markers use `references`; they
are clipped to the plotting region and do not expand its domains. Name each
reference for its accessible description. Dashed/dotted line layers distinguish
trends and targets in addition to categorical hue. Values on different scales
share a sample coordinate; crossing lines do not imply equal units or values.

The compact legend and readout use 12px text, preserving accessible control
heights through Density. `legend="hidden"`, `interactive={false}` and
`presentation="minimal"` remove optional chrome; `expandable={false}` removes
the maximize action. The plot fills its container width. `size` and `height`
control the inline drawing; maximization fills the available viewport instead.
`expanded` and `hiddenSeries` are bindable in Svelte, controlled with
`onExpandedChange` and `onHiddenSeriesChange` in React. Escape restores the
invoking control through Base Dialog. Both views share visibility and inspection.

Both native adapters use the same portable normalization, geometry, clipping,
formatting and token-backed recipes. Svelte lazily loads LayerChart and shape
math; React lazily loads its native SVG plot and shape math, without a Svelte
runtime. The named shell, exact readout and correctly sized placeholder render
on the server. See `/kit/composite-chart`, `/kit/candlestick` and
`/examples/mixed-charts` for working examples and the native API references.

### Comparison workspaces

`Candlestick`, `CompositeChart`, `TimeSeries` and `MetricChart` accept `layout="dense" | "auto" | "roomy"` and `readout="auto" | "inline" | "overlay" | "hidden"` in both native flavors. The default `roomy` preserves the previous inline reading. `dense` overlays readings during hover or keyboard focus, freeing plot space; `auto` does this below a 32rem chart container. Explicit readout placement overrides layout. Hidden readings remain available through the explorer's exact accessible value.

Theme and Density stay independent: select Density on the application ancestor to tighten all spatial roles, then choose layout per chart. Axis and legend text remain readable. Explicit `size` or numeric `height` overrides the adaptive default plot height.

Use `height="fill"` on Candlestick, CompositeChart or TimeSeries inside a bounded grid panel to share the available height between drawing and chrome. Maximization always fills its available region. The application owns panel count, grid arrangement and any narrow-screen scrolling; see `/examples/chart-comparison` for 4, 6 and 9 panels, including a local first-panel override. MetricChart forwards layout/readout to its inline and maximized TimeSeries.

### Real-time charts

All chart types consume ordinary `data` snapshots. `Candlestick`, `CompositeChart`, `TimeSeries` and `MetricChart` expose a shared continuous `timeRange` and a bindable `activeX` timestamp (`onactivexchange` in Svelte, `onActiveXChange` in React). Null clears the cursor and reads the latest observation. Pointer and keyboard inspection report epoch timestamps; selection stays anchored to time as old observations leave a rolling window. The nearest retained observation provides its exact reading. Escape clears inspection. The same cursor and visibility state reach the expanded view.

`timeRange` sets exact numeric/Date sample-axis bounds. Sample inspection is limited to that range and drawing is clipped to it; value axes still describe all supplied observations. Composite categorical axes reject a continuous range. Keep the range and active timestamp in application state to link candles, columns, lines and areas across panels. Linked inspection keeps dense readouts visible until cleared.

Import the portable `createChartStream` helper from `@reddb-io/design-system/data/stream` in either framework. It upserts complete observations by `x` (epoch milliseconds or Date), keeps them ordered, and bounds the receiver with `maxPoints` (600 by default) and optional `windowMs`. Later upserts at the same timestamp replace the observation, including an open candle; omitted fields are not merged. Incoming timestamps must be finite; invalid batches are rejected atomically. Financial aggregation, provider ordering/sequence validation, connection status, authentication, retries and transport remain application-owned.

The external store publishes immutable array snapshots at a configurable `intervalMs` (100 by default). `pause()` freezes publication while the receiver continues trimming; `resume()` immediately publishes the latest bounded data. `reset()` replaces the receiver for a new history snapshot or reconnect and respects pause. `intervalMs: 0` permits an application-owned scheduler using `flush()`. Last unsubscribe cancels scheduled work; `dispose()` permanently releases the receiver and ignores late arrivals. Treat published observations as read-only and dispose only when the owner is permanently retired.

In Svelte, `$stream.data` consumes the store directly. In React, `useSyncExternalStore(stream.subscribe, stream.getSnapshot, stream.getServerSnapshot)` consumes the same contract. Create a stream per mounted owner or SSR request; `getServerSnapshot` retains the deterministic initial view. Subscription cleanup cancels scheduled work, including React StrictMode effect replay; close the application-owned transport in its effect cleanup. Suspend publication for hidden views through the application lifecycle.

The `/examples/realtime-charts` workspace demonstrates 4, 6 or 9 panels, open-candle replacement, coalesced input, retained history, linked cursors and ranges, and a 1,000-update burst. It uses a deterministic simulated feed, with no external service. Drawing retains only the visible sample window plus edge neighbours for continuous lines/areas; value scales and exact readings still use the supplied retained observations. The SVG engines recompute that visible geometry; measure actual panel count, observation count and publication frequency for a Product Surface before committing to a throughput target.

### Analytical comparisons and circular shares

`BarChart` accepts stable categories (`id`, `label`, `value`) or contributions
(`values` keyed by declared `series`). `sort="ascending" | "descending"` orders
category totals without mutating input. It inherits CompositeChart's horizontal
orientation, dense layout, maximization and shared inspection. `columnMode="stacked"`
uses independent positive and negative stacks; `dataLabels="value"`, `showTotals`,
`barPadding` and `categoryLabelAngle` configure dense comparisons.

`PieChart` and `DonutChart` take nonnegative `{ id, label, value }` contributions.
Zero values remain in the exact data table and legend. A zero total has an empty
state. Selection is controlled through `bind:selected` / `onSelectedChange`.
Selecting the same slice again clears selection. Arrow keys move focus between
slices; Enter or Space selects one. Maximize retains the same selection.

Donut `thickness` is a fraction of outer radius, strictly between zero and one
(default `0.25`). A Svelte `center` snippet or React `center(reading)` render
function receives `{ total, selected, value, percent }`. The default center shows
total, then the selected reading. A custom center can ignore selection to stay
fixed. Base `RadialContent` composes optional avatar, title, value and description;
use sufficient diameter when showing all four. Centers must be noninteractive.

`Scatter` and `Quadrant` independently support `xScale` and `yScale` (`linear`
or `log`), `pointLabels`, clipped `highlights` and
`pareto={{ x: "minimize", y: "maximize" }}`. Pareto is separate from `trend`'s
least-squares regression. Log scales require positive observations and domains.
Hidden colliding point labels retain exact values in accessible marks and tables.

Chart `color` values name CSS custom properties, for example
`color="--app-provider-a"`; they are not raw colors. Explicit `series` roles remain available. Named series and categorical observations support their own colors;
comparison and circular charts also accept `palette={{ entityId: "--app-color" }}`.
Explicit item colors win over palette entries. Define application tokens in the
host stylesheet, verify their contrast in both schemes, and use the same stable
ids and palette across related charts. `strokeWidth` configures line outlines;
ring thickness, bar padding and Density remain separate controls.

The Showcase's `/examples/analytical-charts` demonstrates the same data and controls
in Svelte and React. Its data are illustrative, not external model benchmarks.


### Automatic categorical palettes

Omit `color`, `series` and `palette` to use the DS categorical colors without setup.
The chart counts competing identities: up to ten uses `CHART_PALETTE_10`, eleven
or more uses `CHART_PALETTE_40`. Both are scheme-aware `--reddb-color-chart-1`…`40`
tokens, derived from Brand materials. Their first ten positions are identical.
The palettes maximize color separation; labels and selection still carry identity,
especially with forty categories or color-vision differences.

- Pie/Donut, single-series BarChart, BreakdownBar, Scatter/Quadrant, Waterfall and
  Treemap count categories (leaves for Treemap).
- Grouped/stacked BarChart, CompositeChart, named TimeSeries datasets and Radar
  count series/layers. A thousand samples in one series still uses one color.
- Sankey colors nodes; unspecified links inherit their source node.
- Candle rise/fall and sequential heatmap intensity retain their measurement semantics.
  A raw single TimeSeries/Sparkline retains its inherited single-color bridge.

Precedence is item `color`, application `palette[id]`, explicit `series`, then the
automatic color. Partial application palettes leave remaining identities automatic.
Colors are collision-free through forty identities and stable when the same set
is sorted, filtered in the legend, or refreshed. Beyond forty, positions repeat.
Changing the identity set can reassign automatic positions. To retain colors across
changing live membership or compare different subsets, create one shared palette
from the complete identity universe and pass it to related charts:

```ts
import { automaticChartPalette } from "@reddb-io/design-system/data/recipes";
const palette = automaticChartPalette(allEntities);
// <BarChart data={visibleCategories} {palette} />
// <Scatter data={visiblePoints} {palette} />
```

The analytical-charts example includes 10, 11 and 40-category views, an application
palette toggle, a ring-thickness slider, and controls for highlighting a single
quadrant with the exact `highlights` configuration displayed inline.

### DeveloperPanel and DeveloperRequestInspector

`DeveloperPanel` docks arbitrary caller-owned content at the bottom of the viewport or a containing host. It can render plain children without tabs, or host-defined `contexts` and `contextContent`; optional `contextToolbar` and `headerActions` let the host compose its own controls. The panel owns resizing, maximizing and restoring its previous height. Its default name is Developer panel. The entire collapsed bar and empty header space toggle it; tabs and actions retain their behavior. Set `desktopOnly` to hide it below the desktop breakpoint (768 CSS pixels). It does not need requests or any particular application content.

`DeveloperRequestInspector` is an optional Data Kit Composite. It composes the existing ListRow, Badge, Input, Tabs, Toolbar and DescriptionList to inspect a sanitized request snapshot. It can be placed in a panel context or any bounded surface; the application owns collection, redaction, retention and action behavior. Optional `timeLabel` and `source` are display-ready host data and participate in filtering. `requestActions` receives the selected request, while child content supplies an optional Tools view.

```svelte
<script lang="ts">
  import DeveloperPanel from "@reddb-io/design-system/data/DeveloperPanel";
  import DeveloperRequestInspector from "@reddb-io/design-system/data/DeveloperRequestInspector";
  const requests = [{ id: "1", method: "GET", target: "/health", status: "200" }];
  const contexts = [{ value: "requests", label: "Requests" }, { value: "console", label: "Console" }];
</script>
<DeveloperPanel label="Developer panel" {contexts}>
  {#snippet contextContent({ value })}
    {#if value === "requests"}<DeveloperRequestInspector {requests} />{:else}<p>Console output</p>{/if}
  {/snippet}
</DeveloperPanel>
```

With no contexts, pass `children` directly; no tab or request data is required. `contextToolbar` receives the active value, or `content` for a panel without tabs. Set `toolbarContexts` to limit where that toolbar appears. React uses render functions for `contextContent`, `contextToolbar` and `requestActions`.

**BREAKING:** The panel's `requests`, `onrequestschange`/`onRequestsChange` and `requestActions` are deprecated for one release. Move them to `DeveloperRequestInspector` inside a caller-defined Requests context. The compatibility path still renders the existing inspector and Tools content during the deprecation window.

Request timing phases must be supplied measurements; missing DNS, TLS or other timings are never inferred. Drag the upper separator or use Up/Down, Home and End to resize; Maximize fills the viewport or containing host and Restore returns to the previous height.

## Explorers

Each explorer is its own subpath, for example
`import GraphExplorer from "@reddb-io/design-system/data/GraphExplorer"`, and has a
native React adapter with the same props. All of them take a required `label`. The
caller owns the data and every query; an explorer never fetches.

| Component | Required data | What it adds |
|---|---|---|
| `TableExplorer` | `columns`, `rows`, `rowKey` | Filter and edit result rows with stable source identity. `onquery` projects the caller's query, and `changes`/`onchangeschange` hold edits. Follows the collection state contract (`state`, `errorMessage`, `onretry`). |
| `GraphExplorer` | `data` | Networks as canvas, SVG or tables, with community grouping, relationship details and host-owned queries through `onquery`. |
| `DiffExplorer` | `entries` | Search and select caller-supplied changes, then compare fields or read the raw records. |
| `KeyValueExplorer` | `entries` | Browse slash-delimited keys, filter by prefix and inspect original or nested JSON values. |
| `QueueExplorer` | `messages`, `events` | Queue messages, delivery metadata and event envelopes. `onenqueue` leaves insertion to the caller. |
| `EventSeriesExplorer` | `series` | Event rates, metric values and records in bounded time buckets. |
| `StatsExplorer` | `metrics` | Numeric statistics as KPIs, gauges or a table, without changing their readings. |
| `VectorExplorer` | `rows` | Vector metadata, coordinates and scores. `onsearch` runs a cancellable search the caller owns. |

## ActivityTimeline and ProjectionChart

`ActivityTimeline` draws compact parent activities, each with several child
intervals, on one shared time scale (`label`, `rows`, optional `domain`). It
follows the collection state contract, so loading, empty and error states keep
the timeline's frame.

`ProjectionChart` shows a current metric (`value`) beside `recorded`
observations and `projected` values, with `now` marking where one becomes the
other on a fixed `valueDomain`. `annotations` add time references.

## Dashboard filters

Import `createDashboardFilterScope<Query>` from `@reddb-io/design-system/data/dashboard-filters` in a synced React or Svelte application. Declare the typed scope once at module level. Mount its `Provider` with an `initial` query in React, or call `scope.provide(initial)` during parent setup in Svelte. Each dashboard instance owns its state. Descendants read the nearest scope with `scope.useFilters()` (a hook in React and a Svelte readable store).

In plain JavaScript, import `createDashboardFilters(initial)` from `@reddb-io/design-system/data/core`. Its store exposes the same operations as the two framework scopes. `getSnapshot()` returns the current draft and applied query. `subscribe(listener)` immediately emits the snapshot and returns an unsubscribe function.

`edit(next)` changes the draft. `apply()` commits it for all panels, `apply(query)` replaces both queries, and `clear()` restores the initial query. Derive rows, series and metrics from the applied query before sorting or paginating the table. Keep hover, chart inspection and page navigation local.

Use `refine(update)` for an explicit selection that takes effect immediately while another field has pending edits. Return a new immutable query from the pure updater, or the original query for a no-op. The store updates the applied query and draft independently and publishes a single snapshot.

```js
import { createDashboardFilters } from "@reddb-io/design-system/data/core";

const filters = createDashboardFilters({ project: "", recent: false });
filters.edit({ project: "", recent: true });
filters.refine(query => ({ ...query, project: "Design System" }));
// Both queries include the project. Only the draft includes the period.
filters.apply();
```

In the Worktree explorer, selecting a row, a project control below the chart or a KPI action focuses one project. **All projects** removes only that constraint. The KPI actions target the projects with the most measured storage and the most missing readings in the applied results. A measured zero contributes to the series. A missing reading contributes only to the pending count.

For an immediate filter, use a searchable `SearchSelect` per field and call `apply(nextQuery)` in its value-change handler. When the user clears a field, omit its key from the next query and keep the other applied values. The React and Svelte Showcase at `/examples/admin-operations` uses a park filter and a report period. A selected day is stored separately so that **Restore period** keeps the current park. A new period clears the day. The sample uses a fixed UTC clock and exposes only periods supported by the daily data.

| Panel | Filters | Explicit action |
| --- | --- | --- |
| Creation and retirement KPIs | Period, day and park | Focus the first day with the most creations from the creation KPI |
| Time series and daily table | Period, day and park | Select a timestamp or a source row to focus its UTC day |
| Creations by park | Period, day and park | Select a park with the buttons below the chart |
| Inventory and current database count | Park | Select a database row or the largest park from the KPI |
| Registered parks | None | Read the fleet-wide count |

Use `TimeSeries` with `onSelect` in React or `onselect` in Svelte to commit a timestamp. Arrow keys, Home and End inspect it. Enter and Space select it. Resolve the given epoch milliseconds against the report samples before changing the query. Hover and cursor movement stay local. An empty period leaves the inventory available and displays a missing activity value.

### Linking totals, charts and table rows

Import `summarizeDashboard` and `dashboardLeader` from `@reddb-io/design-system/data/core` in JS, React or Svelte. Give the summary all rows matching the applied query. Table sorting and pagination happen afterwards. For a paginated API, compute the full summary on the server or request aggregates with the same filters.

```js
import { dashboardLeader, summarizeDashboard } from "@reddb-io/design-system/data/core";

function panels(rows, refine) {
  const size = summarizeDashboard(rows, row => row.project, row => row.storage);
  const largest = dashboardLeader(size.groups, group => group.total);
  const select = key => {
    if (size.group(key)) refine(query => ({ ...query, project: key }));
  };
  return {
    rows,
    bars: size.groups.map(({ key, total }) => ({ id: key, label: key, value: total })),
    measured: size.total,
    pending: size.missing,
    inspect: largest && (() => select(largest.key)),
    select,
  };
}
```

Call `select(row.project)` for a table activation and `select(bar.id)` for a chart action. Wire `inspect` to the KPI when present. In a Svelte component, derive the panels from the applied rows and pass `filters.refine`. In React, read `refine` from the same filter scope as `applied`.

Both the report and each group expose `count`, `missing` and `total`. A zero is measured. Null, undefined and non-finite readings count as missing. An empty sum is null. Use a stable primitive key and keep amounts in raw units until formatting. `group(key)` returns undefined for an unknown key. The lookup function belongs to the local report. Send the plain totals and group array across a serialization boundary.

`dashboardLeader(choices, score)` selects the first highest finite score in input order when at least two choices exist. Return null to skip an ineligible choice. For example, `group => group.missing || null` suppresses a pending-work shortcut if nothing is missing. Use separate summaries when panels support different filters.

### Dashboard periods

Use `DashboardPeriodFilter` from `@reddb-io/design-system/data/DashboardPeriodFilter` in either synced framework. Pass a visible `label`, a controlled `value` and `onvaluechange` (Svelte) or `onValueChange` (React). The anchored popover keeps neighboring controls available. Choose a start date and an inclusive end date, even across months. After the first date, the shortcuts offer **Only this day** and **Whole week** (Monday through Sunday around the chosen date). A partial selection stays local until completed. The header keeps both bounds visible while browsing. Presets apply immediately.

The default precision is a whole day. Set `precision="minute"` on the web or `.with_time(true)` in GPUI to edit both hours and minutes. A complete valid edit updates the filter while the picker stays open. Web values add `startTime` and `endTime` to the existing ISO dates, for example `{ start: "2026-11-28", startTime: "09:15", end: "2026-11-28", endTime: "10:30" }`. Rust emits `DashboardPeriod::Minutes`. The report zone interprets both clock values. The selected ending minute is included in full.

In Svelte, React and GPUI, Range shows two consecutive months when space permits. The + beside the rolling shortcuts expands named periods in a third column, or below the calendars on narrow screens. Opening and closing the column preserves the visible month and the draft. Choosing a named period applies it immediately. Configure the choices through the report’s presets. GPUI also supports `.shortcuts_beside(true)` for positioning the rolling shortcuts.

With minute precision the hour and minute fields sit beside each endpoint. Type or use the arrow keys to edit a segment. Switching between 12h and 24h preserves the interval. To start in 12-hour mode, use `hourCycle={12}` in Svelte or React, or `.hour_cycle(HourCycle::H12)` in GPUI. The default is 24 hours.

Persist the preset ID (such as `last_24h`) or inclusive ISO calendar dates `{ start, end }`. For every report request, call `resolveDashboardPeriod(period, now, timeZone)` from `data/dashboard-period` or Rust's `period.resolve(now, zone)`. The returned UTC bounds include `from` and exclude `to`. On clear, omit both bounds. Hours are elapsed time. Days and months preserve local clock time. Previous week spans Monday through Sunday, and quarters use Gregorian calendar quarters. Today and quarter-to-date end at the supplied report clock. Restrict `presets` to the resolution your report supports. For a frozen report use its observation cutoff as the clock.

### Choose which panels share a filter

Start with the report's population, time zone, grain and available breakdowns. Two separate marginal distributions (by region and by family, for example) do not tell you the count for a particular region **and** family. A dashboard-wide filter needs either the underlying rows for that intersection or a report that computes it.

| Report | Dimensions supported by the observed data | Where to place the controls |
| --- | --- | --- |
| Client operations | Authorized organization, inventory by status and family, distinct users, five most recent databases | Apply database filters before aggregation and before taking the five rows. A database status has no meaning for the organization-wide user count. |
| Client AI usage | Organization from the session, calendar month, daily UTC totals and a model breakdown for the month | Month above the KPIs, time series and breakdown. A model selector for the daily trend requires daily counts **by model**. Preserve unavailable cached-token readings. |
| Client DBaaS inventory | Organization snapshot with separate region, family and observed-version breakdowns | Use each breakdown to drill into the matching database list. An observation in the last 24 hours describes freshness. Historical date pickers need a historical source. |
| Admin sales and AI usage | Daily series with a fixed 45-day window in São Paulo time. Sales also has separate comparison periods | Place a narrower local window over panels that can be recomputed from the daily series. Label the server's comparison periods independently. |
| Admin operations and DBaaS | Current inventory, family/park or version breakdowns, a 7-day creations comparison and live gateway readings | Put time controls on the creations report when the source supports them. Keep snapshot time, live coverage and the denominator for ratios visible. |
| Admin revenue | Currency and expected/received basis, product breakdowns and comparisons | Scope currency to monetary panels. Apply basis to measures for which both sources exist. Label panels that intentionally compare both bases. |

### SvelteKit recipe for an endpoint-backed dashboard

1. Declare stable, single-valued fields in a shared module. The server-safe helper has the same import in a synced React or Svelte Data Kit. Use the report's wire values and keep translated labels on controls.

```ts
// src/lib/usage-query.ts
import { defineDashboardQuery } from "@reddb-io/design-system/data/dashboard-query";

export const usageQuery = defineDashboardQuery({
  month: { accepts: (v) => /^(20\d\d|[3-9]\d{3})-(0[1-9]|1[0-2])$/.test(v) && !v.startsWith("9999") },
});
export type UsageQuery = ReturnType<typeof usageQuery.read>;
```

2. In `+page.server.ts`, read the URL once. Resolve organization and credentials through the authenticated server context. The route supplies the default for a missing month. Adapt the host loader to its real API signature.

```ts
import { error } from "@sveltejs/kit";
import { loadUsage } from "$lib/server/usage"; // application-owned
import type { PageServerLoad } from "./$types";
import { usageQuery, type UsageQuery } from "$lib/usage-query";

export const load: PageServerLoad = async ({ url, locals }) => {
  let query: UsageQuery;
  try {
    query = usageQuery.read(url.searchParams);
  } catch (cause) {
    if (cause instanceof RangeError) error(400, cause.message);
    throw cause;
  }
  const applied = { month: query.month ?? new Date().toISOString().slice(0, 7) };
  // loadUsage is the application's authenticated report loader.
  const report = await loadUsage(locals, usageQuery.params(applied, ["month"]));
  return { applied, report };
};
```

3. Use a labelled GET form for the month (`Field`, `Input type="month" name="month"`, submit `Button`). Bind KPI, series and table to the same returned report. A copied URL, refresh and Back/Forward then reproduce the applied selection. For richer staged controls, declare `createDashboardFilterScope<UsageQuery>()` once and call `provide(data.applied)` inside a dashboard child keyed by the canonical applied parameters. The key reinitializes draft state when navigation changes the URL. On submit navigate to the validated draft; render results for the query returned by the successful load. In React the equivalent child mounts `scope.Provider` and descendants call `scope.useFilters()`. The local-data composition in Showcase at `/examples/worktree-table` demonstrates Apply, Clear and metric drill-down in both flavors.

4. For multiple endpoints, project the same applied selection onto each endpoint's supported fields using `schema.params(applied, supportedKeys)`. For a fixed report pass `[]`. The resulting string is stable in field declaration order, so a loader can skip a refetch when its parameters stay the same. Scope any cache to the authorized organization and report. When fetching manually, cancel superseded requests or discard their responses so a slow prior query cannot overwrite the current one.

`read` ignores undeclared names, treats empty as absent and throws a `RangeError` for invalid or repeated declared values. `params` creates fresh parameters, skips absent and empty values, and accepts a field's optional wire-name alias (`param`). Merge unrelated route parameters explicitly if the page owns other controls. Keep pagination, sort and chart inspection inside their own panels. Keep IDs as opaque strings and authorization in the application. To implement Reset to defaults after loading a deep link, navigate to the route's default query; the provider's `clear()` restores its mount-time initial value.

## Dashboard panels and saved state

Compose `DashboardGrid` with 4, 6 or 12 tracks. Give `DashboardToolbar` the
applied filters and update them in the owner. Use `VizFrame` for a named panel,
its loading or error state, and optional table or expanded view. Keep the same
`VizSyncGroup` store when switching views.

| Reading | Component | Input |
| --- | --- | --- |
| Current value against a scale | `GaugeChart` | `value` and a descriptive label |
| Actual versus target | `BulletChart` | `items` with value and target in the same unit |
| Change between two readings | `DumbbellChart` | `items` with before and after values |
| Conversion between stages | `FunnelChart` | Ordered `stages` with stable IDs for selection |
| Nested execution time | `FlameGraph` | One `root` with inclusive frame durations |
| Aligned series in separate tiles | `SmallMultiples` | `series` with a shared sample order |
| Variation over many series | `HorizonChart` | `series` with comparable units |
| Latency distribution | `PercentileFan` | Ordered `data` with p50, p90, p95 and p99 |
| Changes of state | `StateTimeline` | `rows` of bounded segments on the same time axis |

Save `JSON.stringify(store.getSnapshot())` with the dashboard's data context.
Restore a trusted snapshot with `createVizSyncStore(snapshot)`. The same JSON
decodes as `VizSyncSnapshot` in Rust. Field names use camelCase. The compact
unit is `duration-ms` and the compact legend placement is `inline-header`.
When reopening a view, clear stale hover coordinates and their source.
GPUI's `VizSyncStore::from_snapshot` already does this. The snapshot stores
chart interaction state. Persist queries and dashboard filter values separately.

## SummaryTable

Use SummaryTable inside a SettingsSection for a short list of saved rules. Supply caption, columns, rows and rowKey. Omit priority on identity and the defining value. Medium priority columns appear at the xl container role and wide ones at 4xl. Cell renderers receive the DataTable context and current tier so narrow rows can fold status into the name. The panel width drives this choice.

Row activation opens the record. Use selectionMode="multi", stable selectedRows and bulkActions for explicit management. Keep actions local and independent of the row activation callback. SummaryTable shares DataTable keyboard handling and density. Use Tiny for 28px rows or Compact for 32px on fine pointers.

## Compact monitors and listings

Import `TimeSeries` from `@reddb-io/design-system/data/TimeSeries` in the selected Svelte or React delivery. Pass the same data and monitor object in either framework.

```ts
const data = [
  { id: "rx", label: "Download", shape: "step", data: download },
  { id: "tx", label: "Upload", shape: "smooth", dashed: true, data: upload },
] as const;
const monitor = {
  view: "sparkline", unit: "Kbps", window: 31,
  counts: devices, countLabel: "Devices", placement: "overlay",
  showPause: true, showAge: true, showTime: true,
} as const;
```

The compact header always uses one row. The title stays pinned, with up to 60% of the available width. Set `titleIcon` to add a glyph, `icons` to replace series names by dataset id, and `countIcon` for the count. Keep descriptive labels in the data. The keyboard explorer and hover titles include them. `legendOverflow: "scroll"` lets the readings scroll horizontally. Choose `"truncate"` for a fixed list ending in an ellipsis when whole readings no longer fit.

Measurements and counts are arrays of `{ x, y }` with epoch milliseconds for x. Supply a fresh array on updates. Share a single numeric scale across compatible line series. Use `step`, `linear` or `smooth` and set `dashed` independently. The application computes aggregates such as mean latency. Keep incompatible units on separate axes or charts. Choose `inspector` for compact axes or `activity` for a larger plot. The `sparkline` view keeps the latest 31 unique timestamps by default. Use a stable component key per device to isolate pause and hover state.

For small integer counts, each square represents one unit. Use `overlay`, `separate`, `only` or `off`. Narrow plots sample the matrix by available width. The cursor reads original observations. Pause, time and age default off. Pause retains a snapshot while the owner continues supplying data. Age uses wall time or the supplied replay clock `now`. Use arrows, Home, End and Escape to inspect or return to the latest point.

Import `emptyListing`, `readListing`, `writeListing` and `ListingSchema` from `@reddb-io/design-system/data/core`. Read from `readListing(url.searchParams, schema)` and pass the result to the view or serialize it with `JSON.stringify`. Use `writeListing(url, state, schema)` to obtain a new URL. The codec retains unrelated parameters and fragments. Repeated `f.<key>` values select alternatives, `q` holds search text, `min` is an integer and `sort` pairs with `dir`. Products own navigation, storage, authorization and remote queries. Keep sensitive text out of shared URLs.
