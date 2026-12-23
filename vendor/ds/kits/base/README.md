# Base Kit

## Density in a panel or section

Load the synced DS stylesheet in your app's Tailwind entry. An Application page
starts at `compact` and any other at `comfortable`. Inside the page, a region
inherits the nearest ancestor's Density. Set `data-density` once on the panel to size its controls.

| Panel setting | Web attribute on the panel | When the page changes from `spacious` to `compact` |
| --- | --- | --- |
| Use parent density | Omitted (`undefined`) | The panel changes from `spacious` to `compact` |
| Tiny | `data-density="tiny"` | The panel stays `tiny` |
| Comfortable | `data-density="comfortable"` | The panel stays `comfortable` |

The four explicit stops are `tiny`, `compact`, `comfortable` and `spacious`.
If you save this preference, clear the saved override for **Use parent density**.
Saving the currently resolved stop would pin the panel to that value.

### Svelte

With `"framework": "svelte"`, the switch starts in inherited mode. Turn it
off to compact the developer panel while the article keeps the page's spacing.

```svelte
<script lang="ts">
  import { Switch } from "@reddb-io/design-system/base";

  let useParent = $state(true);
</script>

<main data-density="spacious">
  <article><h1>Query reference</h1></article>
  <aside aria-label="Developer panel" class="sticky bottom-0"
    data-density={useParent ? undefined : "tiny"}>
    <Switch label="Use parent density" bind:checked={useParent} />
  </aside>
</main>
```

### React

With `"framework": "react"`, use the same attribute and handle the switch's
boolean change event.

```tsx
import { useState } from "react";
import { Switch } from "@reddb-io/design-system/base";

export function QueryReference() {
  const [useParent, setUseParent] = useState(true);

  return (
    <main data-density="spacious">
      <article><h1>Query reference</h1></article>
      <aside aria-label="Developer panel" className="sticky bottom-0"
        data-density={useParent ? undefined : "tiny"}>
        <Switch label="Use parent density" checked={useParent} onCheckedChange={setUseParent} />
      </aside>
    </main>
  );
}
```

To check your integration, inspect the panel while toggling the switch.
The attribute disappears when inheritance is active. Changing an ancestor's
Density then updates the panel's control heights, gaps and insets.

### Quiet defaults at Tiny in the Application Theme

Inside a region at Tiny in the Application Theme, a control with no emphasis
set draws its quiet form:

- Tabs: `text`.
- ToggleGroup and Input: `filled`.
- Disclosure: `flush`.
- Badge: a toned Badge is `neutral` (its ink on the shared muted fill), and a
  neutral Badge is `text`.
- Button at `xs` and below with no `variant`: `text`. An explicit `ghost` stays
  ghost, and IconButton keeps its ghost, because its hover fill is the only
  affordance an icon-only button has.

An explicit prop always wins. Other Theme × Density cells keep their defaults.

A raw `data-density="tiny"` attribute alone styles the region but does not
switch these defaults. Components can't read the DOM while they render on the
server, and no class may select an appearance axis. Set the region with
`AppearanceRegion`, which writes `data-theme`/`data-density` and tells the
components inside. A nested region resets the defaults from its own axes.
A product that writes the attributes itself can opt in beside them:
`setQuietDefaults({ theme, density })` in Svelte, or `<QuietDefaultsProvider
theme density>` in React. Components read the region through
`getQuietDefaults()` (Svelte) or `useQuietDefaults()` (React). In GPUI, an
unset variant reads `Appearance::quiet_defaults()`, which is the region's
Density and Theme.

```svelte
<AppearanceRegion theme="application" density="tiny">
  <Input aria-label="Filter rows" />  <!-- filled -->
  <Button size="xs">Copy</Button>     <!-- text -->
</AppearanceRegion>
```

## Request state around real components

`ContentState` composes `Skeleton`, `EmptyState` and `Alert` around caller-owned
content. Pass an explicit `state`: `loading | ready | empty | error`, and a
required region `label`. It never fetches, guesses whether a value is empty, or
starts artificial loading timers. A KPI of zero is valid ready content.

```svelte
<ContentState state={pending ? 'loading' : error ? 'error' : rows.length ? 'ready' : 'empty'}
  label="Query results" shape="table" rows={6} columns={columns.length}
  height="calc(var(--reddb-spatial-control-height-md) * 12)"
  errorMessage={error ?? undefined} emptyTitle="No matching rows">
  <Table {columns} {rows} caption="Query results" />
  {#snippet empty()}
    <EmptyState title="No matching rows" description="Try a broader query." />
  {/snippet}
</ContentState>
```

The Table above is the Data Kit's canonical Table. Keep its own `empty` slot
when headers and filters should stay visible; put ContentState around it when
the whole region should change. For a metric, keep `state="ready"` for valid
zero values. Skeleton `shape`, `rows`, `columns` and `animated` configure the
default loading content; with a `height` and no `rows`, its rows fill that height. A `loading` snippet replaces it with a whole dashboard.
The optional `empty` snippet replaces the default zero state. `failure(message)`
replaces the default error alert and can supply a real retry action. React uses
render content for loading/empty and a message callback for failure.

The named region owns `aria-busy`. Its single polite live message sits outside
that busy subtree; default errors use Alert's assertive announcement instead.
Applications may override `announcement`, including an empty string, and own
focus, request cancellation and error recovery. Keep controls outside a region
that is replaced, and preserve ready content during background/realtime refresh.

### Reserve the final viewport before loading

For layout stability, pass `height` before the request starts: positive pixels,
a definite CSS length or a Density token calculation. `height="fill"` fills a
parent whose height is already bounded. The same outer box remains in loading,
ready, empty and error, with native keyboard-accessible scrolling for content
that exceeds it and a stable scrollbar gutter. This includes table headers,
rows, controls and paging, or chart titles, plot, wrapped legends and readouts.
Reserve the entire component viewport, not just its drawing.

Without a declared height or a caller-owned bounded layout, ContentState follows
its content. Matching a skeleton `shape` alone cannot predict the final height of
unknown rows, images or wrapping text. `min-height` alone also allows growth.
Do not measure a loaded component and set its height afterwards: the first
response would already have moved the page. Give images intrinsic dimensions
and keep the same responsive size contract on both sides of a request.

The real catalogue reference shares the viewport sizes between skeletons and
components, and retains its height on HTTP failure. Browser tests compare every
individual region and the following content at phone and desktop widths in all
appearance cells, and observe layout shifts during the actual response swap.

`/examples/loading-states` reads the real `/ai/index.json` catalogue over HTTP,
derives KPI and chart values from that response, and renders the actual Data
Table, KpiCard, BarChart and DonutChart. It demonstrates optional illustrated
empty slots, a real HTTP error, retry, cancellation and native Svelte/React
composition. “Load catalogue” restarts the initial-load demonstration; the
component itself does not impose that policy on product refreshes.

## Loading silhouettes

`Skeleton` reserves the outline of incoming content without fetching data or
importing a chart engine. Existing `text`, `rectangle` and `circle` shapes retain
their defaults. The ready-made shapes are `table`, `kpi`, `bar`, `column`, `line`,
`area`, `combo`, `pie`, `donut`, `radial`, `candlestick`, `scatter`, `heatmap`,
`graph`, `list`, `document`, `card` and `detail`: a page about one thing, with its
title and action, tabs, cards and facts.

```svelte
<script>
  import { Skeleton } from '@reddb-io/design-system/base';
</script>

<Skeleton shape="table" rows={6} columns={5} label="Loading query results" />
<Skeleton shape="kpi" label="Loading throughput" />
<Skeleton shape="area" label="Loading traffic" />
<Skeleton shape="donut" animated={false} label="Loading usage" />
<Skeleton shape="detail" rows="fill" label="Loading organization" />
```

A silhouette follows the box it gets instead of stretching over it. A text line
keeps its thickness and stops at a natural length, so a wide page never draws a
slab; discs, dots and strokes keep their size; and a table drops the columns that
would become unreadable in a narrow box. It answers to its own width, not the
window's, so the same skeleton works in a page, a pane or a card.

`rows="fill"` loads a whole page or pane. Rows repeat to the end of the space and
fade out there, so the page never shows five rows over an empty screen, and never
gains a scrollbar. Inside a parent with a definite height it is plain
`height: 100%`. In a page that only scrolls it measures what is left below it once,
before the first paint, and again when the window changes size; server HTML reserves
eight rows until then. A table, list, document and detail repeat; charts and a card
grow, and a KPI keeps its size. Collections take the same value as
`loadingRows="fill"`.

The same canonical imports and props apply after Sync selects React; use
`className` in React and `class` in Svelte for local bounds. Geometry and counts
are shared between both adapters. Bounds follow Density, while circle and
rectangle keep their existing dimensions for compatibility. Match the final
content's dimensions with classes to avoid layout shifts.

`rows` defaults to 5 (integers 1–20, or `fill`), `columns` to 4 in a table and 12
in a heatmap (integers 1–12). Counted rows apply to table, list and heatmap; columns to table and heatmap. Charts have fixed neutral
silhouettes with no real values, legends or percentages. A radial skeleton is
not a determinate progress indicator. The shapes need no external SVG or fonts.

Skeletons are decorative by default and never enter the tab order. Give a single
owner a `label`, or put decorative skeletons inside a region that owns `aria-busy`
and its loading announcement. Do not label every cell. `animated={false}` stops
the pulse; `prefers-reduced-motion` always stops it. Use initial-load skeletons
only while content is pending. Preserve visible data during background/realtime
refreshes, and replace completed loads with content, an EmptyState or an error.

The native gallery at `/kit/skeleton` compares all twenty-one shapes, animation and
row/column controls under every Theme, Color Scheme and Density.

## Numeric entry and rich choices

`NumberField` composes Field, Input and Button. Supply a visible `label`, bind
`value` (`number | null`), and optionally choose finite `min`, `max` and positive
`step` constraints. Native numeric entry owns keyboard stepping, decimal alignment,
validation and form submission. Invalid typed values stay visible. Both stepping
buttons share Input's `size`; readonly and disabled fields cannot step.
`help`, `error` and `required` use Field's canonical accessible relationships.
Native form resets update the binding and call `onvaluechange` once. An external
null clears the field. Applications own persistence, quotas and validation copy.

`RadioGroup` retains its default list and native radio behavior. Set
`variant="cards"` for responsive bordered choices. Options accept `description`
for context or an unavailable reason; `optionMedia(option)` supplies noninteractive
media or metadata beside the canonical label. Do not nest links or buttons inside
a radio label. Labels name the choice; descriptions are associated separately.
The application still owns selection, business rules and form submission.

Dialog and Drawer accept `header`, a snippet receiving `{ close }`. It
replaces the visible title and standard close control; the required `title`
remains their accessible name. A custom header keeps the body in one scrolling
region. The Drawer showcase demonstrates summaries, member search,
shared-content tabs, previews, return navigation and a persistent footer.

The parent Kit every other Kit inherits, routed to every consumer.
Its `kit.json` declares `audience: "*"` and no `parents` — it is the root of
the Kit graph, and every other Kit in `kits/` declares it as a parent.

## Why it exists

A component that every application needs — the Logo first — should not oblige
an application to pull a sibling Kit to reach it. So the Base Kit is delivered
by inheritance: `ds-sync` resolves a declared Kit's parents transitively, so a
consumer that declares **any** Kit receives this one too, and a consumer that
needs nothing else may declare `base` alone.

Nothing in the Sync knows the name `base`. "Routed to every consumer" holds
because every Kit declares the parent, which is checked on the DS side by
`scripts/producer/test/kits.test.ts` — a Kit added without that declaration
fails there instead of quietly reaching only the consumers that name it.

## What is in it

The universal **Alert**, **Notification**, **EmptyState**, **AspectRatio**, **ContentMask**, **Button**, **Card**, **CodeBlock**, **Container**, **ControlGroup**, **Divider**, **Kbd**, **Link**, **Stack**, **SkipLink**, **Dialog**, **Drawer**,
**AlertDialog**, **Tooltip**, **Label**, **Field**, **Fieldset**, **Form**, **Input**, **Textarea**,
**FileInput**, **OneTimeCodeInput**, **Select**, **Checkbox**, **RadioGroup**, **Switch**, **Slider**,
**Rating**, **ToggleButton**, **ToggleGroup**, **Progress**, **RadialProgress**, **Meter**,
**LoadingIndicator**, **Skeleton**, **Statistic**, **Countdown**, **Timeline**, **Calendar**, and
**RangeCalendar**, **DateField**, and **DateRangeField** contracts, and the **Logo** with the Marks it places.
`src/index.ts` carries the
`BASE_COMPONENTS` list, pinned against the files on disk by
`test/components.test.ts`, so a component added here cannot go unexported.

The bar for entry is higher than the application Kit's, not lower: a component
here reaches every audience, so it must be cross-audience by nature.

## The Button

Button preserves the platform instead of wrapping it in a smaller API. With no
`href` it renders a native `<button>` and passes native attributes and handlers
through; with `href` it renders a native `<a>`. Disabled and loading buttons use
the platform's disabled state. Because anchors have no equivalent, an inert
anchor withholds its destination and tab stop and exposes `aria-disabled`.
Loading also exposes `aria-busy` and keeps the label beside a decorative
spinner. Always bind `loading={pending}` on buttons that trigger async API
calls (releasing `pending = false` in `finally`) so controls lock during flight
and prevent duplicate submissions. Both `primary` and `secondary` variants
carry the `tactile` press-scale and hover sheen (`reddb-sheen`) automatically
when the document runs in default `tactile` motion.

The public `variant`, `size`, and `block` axes are enumerated by
`BUTTON_VARIANTS` and `BUTTON_SIZES`. The exported `button` and `buttonSpinner`
variant functions are Extension Seams: a Product Application can compose the
canonical classes onto its own element or build an explicitly named local
specialization without copying Button's behavior. The seams are optional;
vendored source remains application-owned and may still be changed directly.

Base is Button's only canonical source and public export. A Product Application
that declares the Application Kit receives Base through the Kit's `parents`
edge and imports Button from the explicit Base subpath; the child Kit neither
shadows the name nor replaces its behavior.

## Link, Kbd, and CodeBlock

Link is always a native `<a>`. Its persistent underline distinguishes it from
surrounding prose without relying on colour, while its focus ring makes the
platform keyboard stop visible. Native destinations, relationships, download
behavior, and caller attributes pass through unchanged.

Kbd renders the platform's `<kbd>` semantics. A chord accepts its keys as a
list, renders one cap per key, and keeps the visual separator out of the
assistive-technology reading. Cap size follows the typography it sits in;
only the gap between caps follows the nearest Density scope.

CodeBlock preserves the caller's source exactly in native `<pre><code>`
semantics. Its keyboard-focusable copy affordance composes the canonical Base
Button and copies that exact source rather than reading normalized markup.
Language labels and source remain caller content; page layout stays outside
the component.

`language` labels the block and highlights it. Known languages are `sql`
(including RedDB's document, graph, vector and queue commands), `json`,
`typescript`, `javascript`, `bash`, `rust`, `python`, `go`, `xml`, `css`, `yaml`
and `toml`, each under its usual names too: `ts`, `tsx`, `TypeScript`, `shell`,
`html`, `svelte`, `yml`. Highlighting happens during render, so prerendered HTML
already has its colours, and code above 50,000 characters stays plain.

- For a language the DS does not know, pass a `grammar`: `tokenize(code)` returns
  tokens whose `kind` is `keyword`, `type`, `function`, `string`, `number` or
  `comment`.
- For a label that is not the language, pass both:
  `<CodeBlock language="Policy" grammar={codeGrammar("sql")} … />`.
- `grammar={false}` keeps the code plain.

CodeBlock and CodeField include SQL and JSON. `rql`, `redql` and `sql`
select the same grammar. A browser using source or compiled delivery downloads
the shared highlighter and the requested language only when it needs them.
Blocks and fields on the page share the download, even across aliases such as
`js` and `javascript`.

- A block coloured on the server keeps its colours without a request until its
  source changes. A searchable block loads its grammar to update matches.
- An editable field requests its language on mount. The native input remains
  usable while colours arrive. A supplied grammar takes precedence.
- For offline use, include the shared highlighter and the grammars needed by
  interactive examples in the page's cache.

ProseHtml, direct calls to `codeGrammar` or `resolveCodeGrammar`, and the
single-file `bundle` format still include every language. Server-only rendering
sends no highlighting scripts to the browser.

In development the Kit warns once in the console when a `language` is unknown,
when the DS stylesheet or the Theme a region names is not loaded, and when
Tailwind has not generated the token colours.

```svelte
<script lang="ts">
  import { CodeBlock, Kbd, Link } from "@reddb-io/design-system/base";
</script>

Read the <Link href="/guide">guide</Link>, then press <Kbd keys={["Ctrl", "K"]} />.

<CodeBlock language="TypeScript" code={'const ready = true;'} />
```

### Static pages without framework hydration

Render CodeBlock with either native framework on the server, then activate just
its copy feedback and keyboard overflow region with the portable interaction seam:

```ts
import { enhanceCodeBlocks } from "@reddb-io/design-system/base/interaction";
const dispose = enhanceCodeBlocks(document.querySelector("article")!);
// Before removing the page, or hydrating these blocks with React/Svelte:
dispose();
```

For selective Sync include both the server component and portable entry:

```json
{ "base": ["CodeBlock"], "base/interaction": ["enhanceCodeBlocks"] }
```

The enhancer loads no renderer and preserves the server's translated copy,
error and region labels. Clipboard denial announces a retry; copied source keeps
its exact whitespace. Overflow adds a named keyboard region only while needed.
Repeated calls skip active blocks; each disposer releases only its own blocks
and restores the original markup. Call it again for newly inserted static blocks.
Each block has one owner: static enhancement or native framework hydration.
Dispose the enhancer before hydrating that DOM. Reactive pages continue to use
the regular component without this helper. HTML/CSS remain application-owned;
this helper activates only CodeBlock, not arbitrary Kit interactions.

## Alert and Feedback Roles

Alert requires one DS-owned `feedback` meaning: `info`, `success`, `warning`, or
`danger`. Success and warning updates use the polite `status` role; danger is
an assertive `alert`, so errors reach assistive technology without relying on a
visual-only convention. Callers may provide a visible `title`, arbitrary
message content, native `<div>` attributes, and additional classes.

The exported `alert` function is the optional appearance Extension Seam. Its
classes name only `--reddb-color-feedback-*` semantics. Theme owns the current
Brand-material mapping behind those meanings, so a Brand Sync can replace a
temporary material without changing Alert's public API or behavioral tests.

```svelte
<script lang="ts">
  import { Alert } from "@reddb-io/design-system/base";
</script>

<Alert tone="danger" title="Deployment failed">
  The previous release is still serving traffic.
</Alert>
```

## Snackbar

Use Snackbar for a short message with an optional action. The discreet
presentation colors its status mark. Tonal also colors the surface and
border. The host controls visibility and the timer, including pause on focus.

~~~svelte
<Snackbar message="Achievement unlocked" tone="success"
  action={{ label: "View achievement", icon: "eye", variant: "primary", onaction: open }} />
~~~

~~~tsx
<Snackbar message="Save failed" tone="danger" presentation="tonal"
  action={{ label: "Retry", onaction: retry }} />
~~~

Set `position` to `top-start`, `top-center`, `top-end`, `bottom-start`,
`bottom-center` or `bottom-end` to anchor the capsule. Omit it to keep the
inline layout. Mount anchored capsules at the viewport or in a containing
overlay. In right-to-left layouts, start and end follow the reading direction.

`motion="auto"` enters from the vertical anchor and fades an inline capsule.
Choose `from-top`, `from-bottom`, `from-left`, `from-right` or `fade` to
override it independently. The entrance takes 250 ms and the exit takes 150 ms.
Directional entrances travel one control height plus the edge inset as the capsule fades in.
Keep the component mounted while switching `visible` off to play the exit.
Reduced motion applies the final state immediately. In the achievement Showcase,
**Ver animação** plays one entrance on request when reduced motion is active.

In GPUI, set `.position(SnackbarPosition::TopEnd)` and
`.motion(SnackbarMotion::FromTop)`. The parent supplies a positioned region.
Set `.leaving(true)` and unmount after `Snackbar::TRANSITION` for a timed exit.
`present_with` adds interaction to the capsule while retaining its placement.
For a user-controlled preview, `entrance_frame` renders one static sample from 0 to 1.

Both web adapters accept `leading` before the message and `actionVisual` inside the
circular button. Pass a Svelte snippet or a React node containing a Base Icon,
an image, an Avatar or short initials. The button takes its accessible name from
`action.label`. Keep the visual decorative and put its meaning in the message
or the action label. For a built-in glyph, pass its name in `action.icon`.

~~~svelte
<Snackbar message="Workspace updated" action={{ label: "Open workspace", onaction: open }}>
  {#snippet actionVisual()}<Avatar name="RedDB" fallback="RD" size="sm" />{/snippet}
</Snackbar>
~~~

~~~tsx
<Snackbar message="Workspace updated" action={{ label: "Open workspace", onaction: open }}
  actionVisual={<Avatar name="RedDB" fallback="RD" size="sm" />} />
~~~

In GPUI, use `.leading(element)` for the prefix and
`Snackbar::visual_action(&appearance, id, label, variant, element, cx)` for the
circular button. `Snackbar::view_action` supplies the eye.

Build a `base::Snackbar` with `.tone(Tone::Danger)`,
`.presentation(SnackbarPresentation::Tonal)` and an optional native
button via `.action(button)`. Run the synchronized Base example
`achievement_snackbar` to try both schemes, progress and retry.

## Notification and EmptyState

Notification composes Alert's polite/assertive Feedback Role semantics with a
canonical Button dismissal control. Its required title is always inside the
live announcement, the optional detail remains caller content, and dismissal
removes the transient surface and calls `ondismiss`. Placement, stacking, and
the decision to create or expire a notification remain consumer arrangement.

EmptyState is the canonical zero-data surface inherited by every Kit. Its
required title says what is empty; optional description, decorative media,
literal hint, and action snippets let the consumer explain why and supply its
own way out without turning page-specific business content into DS content.

```svelte
<script lang="ts">
  import { Button, EmptyState, Notification } from "@reddb-io/design-system/base";
</script>

<Notification tone="success" title="Deployment complete">
  The new release is serving traffic.
</Notification>

<EmptyState title="No nodes yet" description="A node appears here as soon as one joins.">
  {#snippet actions()}<Button>Add a node</Button>{/snippet}
</EmptyState>
```

Their exported `notification` and `emptyState` functions are optional
appearance Extension Seams. Spatial values use Density roles, Feedback Role
colour stays Theme-owned through Alert, and neither component selects Theme,
Color Scheme, or Density for its caller.

## ScrollArea, Swap, AppearanceSwitch, and SectionHeading

ScrollArea is a named native overflow region with a guaranteed keyboard stop.
The caller owns its size constraint and content; the component owns overflow
direction, visible focus, and the Density-backed inset that makes contained
content readable at every local stop.

Swap composes ToggleButton rather than creating another pressed-state model.
Its stable `label` names the control while caller-owned `off` and `on` snippets
replace one another. The `swapped` state is bindable and the `onchange`
callback reports each native activation.

AppearanceSwitch composes Field and Select for one independent `theme`,
`color-scheme`, or `density` axis. Options remain caller-owned, the selected
value is applied to exactly one `data-*` attribute, and one storage key per
axis restores a valid value once enabled options are available. Loading an
empty list leaves the saved preference and the current scope intact.
`root` and `storage` are injectable so a
consumer may target an appearance scope or persistence adapter without
coupling Base to an application store.

SectionHeading is the cross-audience section title. `level` selects native
outline depth from `h2` through `h6`; `size` selects visual weight separately.
Optional supporting copy, rule, and caller-owned actions do not make it a page
heading or a business-content assembly.

```svelte
<script lang="ts">
  import {
    AppearanceSwitch,
    ScrollArea,
    SectionHeading,
    Swap,
  } from "@reddb-io/design-system/base";

  const themes = [
    { value: "application", label: "Application" },
    { value: "marketing", label: "Marketing" },
  ];
</script>

<SectionHeading title="Deployments" level={3} size="lg" />
<ScrollArea label="Recent deployments" class="max-h-64">…</ScrollArea>
<Swap label="Show deployment detail">
  {#snippet off()}Summary{/snippet}
  {#snippet on()}Detail{/snippet}
</Swap>
<AppearanceSwitch label="Theme" axis="theme" options={themes} />
```

## Badge, Indicator, and StatusIndicator

Badge is a short text status marker that can sit inside running text. Its
`neutral`, `primary`, and `outline` variants are emphasis only: caller-owned
text is required and always rendered, so a background or border can never be
the whole message. Badge remains a non-interactive `<span>`; linked or pressed
behavior belongs to the corresponding native control wearing the exported
`badge` classes.

Indicator owns only logical marker placement. Its required `marker` snippet may
contain Badge, StatusIndicator, or consumer content at one of eight start/end
anchors. The anchored child keeps its native element, keyboard behavior, and
focus; Indicator adds no control or business status of its own.

StatusIndicator pairs a decorative mark with required status text. `showLabel`
may visually hide that text, but it remains screen-reader content and the mark
is always hidden from assistive technology. Its stable meanings are `neutral`
plus Alert's canonical `success`, `warning`, and `danger` Feedback Roles, so
the Theme mapping is composed rather than redefined.

```svelte
<script lang="ts">
  import { Badge, Button, Indicator, StatusIndicator } from "@reddb-io/design-system/base";
</script>

<p>The release is <Badge tone="success" variant="filled">stable</Badge>.</p>

<StatusIndicator label="Available" status="success" />

<Indicator position="top-end">
  {#snippet marker()}
    <StatusIndicator label="3 warnings" status="warning" showLabel={false} />
  {/snippet}
  <Button>Review deployment</Button>
</Indicator>
```

The exported `badge`, `indicator`, and `statusIndicator` functions are optional
appearance Extension Seams. Their spatial roles resolve through the active
Density scope, and none selects Theme, Color Scheme, or Density for a consumer.

## Switch and neutral surfaces

Neutral Card now uses the raised surface with its quiet border and no default
shadow, separating a card from the canvas in the dark Color Scheme. Explicit
`raised` adds the complete border/shadow treatment. Feedback tones keep their
paired surfaces and copy. A continuous surface can explicitly use `bg-background`.

Switch separates its painted track and centred thumb from the native input's
hit area. Density controls their proportions, while a coarse pointer still
receives a target of at least 44px without enlarging the visual switch. Native
form semantics, label association, keyboard handling, validation, disabled and
reduced-motion behavior remain intact.

## Dialog, Drawer, AlertDialog, and Tooltip

Dialog also accepts `size="xl"`, using the DS wide container for expanded
charts and detail tables. Its existing sizes remain unchanged.

Dialog owns the complete modal lifecycle behind one Base API. Its visible
`title` labels the native dialog, an optional `description` is associated with
it, focus enters the modal and cannot Tab outside it, Escape and the visible
close control dismiss it, and focus returns to the invoking trigger. The
trigger's `triggerLabel` remains its accessible name when custom trigger
content is rendered. Dialog uses the platform's modal top layer
while keeping these observable behaviors in the DS contract.

`open` is bindable and `onopenchange` reports every open and close, whatever
caused it. Omit `triggerLabel` to render no trigger at all and open the Dialog
from a menu item, a command or a route with `bind:open`. A click outside the
surface dismisses it unless `dismissible={false}`; page scroll is locked while
any modal is open; `size` (`sm`, `md`, `lg`) sets its measure; and title and
description ids come from `$props.id()`, so they match between server and
client.

Drawer composes that lifecycle and anchors the same modal contract to the
`top`, `right`, `bottom`, or `left` edge. Its edge is structural; its inset,
colour, and motion remain token-backed, so Theme, Color Scheme, and nested
Density scopes stay caller-owned.

AlertDialog composes Dialog and Button for one destructive decision. It uses
the `alertdialog` role, focuses the safe action first, ignores outside clicks,
and restores invoking focus after cancel, confirmation, or Escape. The
confirmation wears the `danger` intent, never the Brand accent. Callers own the
consequence through `onconfirm` and all explanatory content; when `onconfirm`
returns a promise the confirmation shows its busy state and the dialog closes
only once the promise fulfils, staying open on rejection so the caller can
report why.

Tooltip is supplemental by construction. Its required `label` is the trigger's
complete accessible name; `content` supplies additional description and is
never the only carrier of what the control does. Keyboard focus and pointer
hover expose the same `role="tooltip"` content, blur and pointer exit close it,
and Escape dismisses it without moving focus. To describe an element you
already render — an icon Button, a link — pass a `child` snippet and spread
its `props` onto that element; it then owns its accessible name and `label` is
not needed.

All four capabilities expose token-only appearance seams. Drawer additionally
exports `DRAWER_SIDES`; AlertDialog exports its action-layout seam.
Their motion transitions include an explicit reduced-motion path and their
public showcase routes render across every Theme × Color Scheme × Density cell.

```svelte
<script lang="ts">
  import { AlertDialog, Dialog, Drawer, Tooltip } from "@reddb-io/design-system/base";
</script>

<Dialog triggerLabel="Edit deployment" title="Edit deployment">
  {#snippet trigger()}Edit{/snippet}
  <p>Caller-owned modal content.</p>
</Dialog>

<Drawer triggerLabel="Open filters" title="Filters" side="right">
  <p>Caller-owned filter controls.</p>
</Drawer>

<AlertDialog
  triggerLabel="Delete deployment"
  title="Delete deployment?"
  confirmLabel="Delete"
  onconfirm={deleteDeployment}
>
  <p>This cannot be undone.</p>
</AlertDialog>

<Tooltip label="Copy connection string" content="Copies the value to your clipboard">
  Copy
</Tooltip>

<!-- Controlled: no DS trigger, opened from anywhere. -->
<Dialog title="Rename collection" bind:open={renaming} size="sm">
  <Input aria-label="Name" bind:value={name} />
</Dialog>

<Tooltip content="Copies the value to your clipboard">
  {#snippet child({ props })}
    <Button {...props} variant="ghost" aria-label="Copy">…</Button>
  {/snippet}
</Tooltip>
```

## Popover and LinkPreview

Popover is the canonical interactive anchored overlay. It composes the Base
Button with Bits UI's non-modal dialog behavior: collision detection keeps the
surface inside the viewport, focus enters caller-owned content, Escape and an
outside interaction dismiss it, and focus returns to the trigger. Required
`triggerLabel` and `contentLabel` names keep both ends of the relationship
explicit; side and alignment are preferences that may flip to avoid a viewport
edge.

LinkPreview keeps its trigger a native link. Keyboard focus and pointer hover
open the same collision-aware preview, focus remains on the link, Escape closes
the preview, and navigation still works when preview behavior is unavailable.
Its content supplies context rather than actions, so it never introduces a
focus trap.

The exported `popover` appearance seam contains the shared token-only anchored
surface. `linkPreview` extends it instead of restating the surface contract.
Both keep Theme, Color Scheme, Contrast, and Density selection outside their
APIs; spatial values remain live Density roles in nested scopes.

```svelte
<script lang="ts">
  import { LinkPreview, Popover } from "@reddb-io/design-system/base";
</script>

<Popover triggerLabel="Open filters" contentLabel="Deployment filters">
  <button type="button">Apply filters</button>
</Popover>

<LinkPreview href="/clusters/primary" label="Primary cluster" previewLabel="Primary cluster preview">
  Healthy in sa-east-1
</LinkPreview>
```

## WindowControls

A desktop application (Tauri, Electron) draws its own title bar: put
`WindowControls` in the trailing actions of the `Navbar` and wire each callback
to the host window through `onaction`. Minimize, maximize and close use thin title-bar glyphs;
close turns to the danger fill on hover. While `maximized` is true, the middle
button restores the window. Hide minimize or maximize for dialog windows. A page
in the browser never shows these buttons.

```svelte
<script lang="ts">
  import { Navbar, WindowControls } from "@reddb-io/design-system/base";
  import { getCurrentWindow } from "@tauri-apps/api/window";
  const appWindow = getCurrentWindow();
  let maximized = $state(false);
</script>

<Navbar logo label="Red UI">
  {#snippet actions()}
    <WindowControls {maximized} onaction={async action => {
      if (action === "minimize") await appWindow.minimize();
      else if (action === "close") await appWindow.close();
      else { await appWindow.toggleMaximize(); maximized = await appWindow.isMaximized(); }
    }} />
  {/snippet}
</Navbar>
```

React uses the same props, with `onAction`.

## DropdownMenu and NavigationMenu

DropdownMenu is the canonical command menu over a Base Button. Its items may
be a flat list or named groups; Bits UI supplies the roving focus, typeahead,
selection, collision handling, Escape dismissal, and focus return. Link rows
remain native anchors, disabled rows stay perceivable and are skipped, and the
surface composes the exported `popover` appearance rather than restating an
anchored overlay.

NavigationMenu is the canonical list of destinations. Direct entries remain
native links while a section opens a Popover-composed surface of related links.
The top level roves in either horizontal or vertical orientation, current-page
state is carried by `aria-current`, and Escape dismisses an open section without
leaving focus behind.

Both capabilities expose only token-backed size and orientation seams. Theme,
Color Scheme, Contrast, and Density stay in the surrounding cascade, including
when either menu is mounted inside a nested appearance scope.

## Navbar, Breadcrumbs, Pagination, and Steps

The four wayfinding contracts keep current position in native semantics rather
than in colour. Navbar composes Base Link and Button into brand, links, and
actions regions; its responsive arrangement is selected in CSS, while its
collapsed disclosure restores focus on Escape. Breadcrumbs announces exactly
the caller-designated current page. Pagination gives every numeric destination
an explicit page label and marks the current page. Steps uses an ordered trail,
`aria-current="step"`, a visible completion check, and completion text.

Callers own destinations, labels, brand/action content, and page arrangement.
The exported `navbar`, `breadcrumbs`, `pagination`, and `steps` appearance seams
use live semantic colour and spatial roles without selecting Theme, Color
Scheme, Contrast, or Density.

```svelte
<script lang="ts">
  import { Breadcrumbs, Navbar, Pagination, Steps } from "@reddb-io/design-system/base";
</script>

<Navbar links={[{ id: "home", label: "Home", href: "/", current: true }]} />
<Breadcrumbs items={[{ id: "home", label: "Home", current: true }]} />
<Pagination pages={[{ page: 1, href: "?page=1", current: true }]} />
<Steps items={[{ id: "review", label: "Review", state: "current" }]} />
```

```svelte
<script lang="ts">
  import { DropdownMenu, NavigationMenu } from "@reddb-io/design-system/base";
</script>

<DropdownMenu
  triggerLabel="Actions"
  contentLabel="Deployment actions"
  items={[{ id: "restart", label: "Restart", onselect: restart }]}
/>

<NavigationMenu
  label="Primary"
  items={[
    { id: "overview", label: "Overview", href: "/overview", active: true },
    {
      id: "learn",
      label: "Learn",
      links: [{ id: "docs", label: "Documentation", href: "/docs" }],
    },
  ]}
/>
```

## Container, Stack, and SkipLink

Container is the Base content boundary: full width until a canonical maximum,
centered, with an inline inset that names the Density axis's `inset-md` role.
Its width is structural and does not change by Density; its inset remains a CSS
variable reference, so a nested Density scope re-resolves it without changing
markup or selecting an axis in the component.

Stack puts its children in vertical or horizontal flow across every Density
tier: component gaps (`sm`, `md`, `lg` for tight groups inside one control),
layout gaps (`layout-sm`, `layout-md` [the default], `layout-lg` between
sibling Cards, fields, or page blocks), and `section` between major bands.
Use `gap="layout-md"` or `gap="layout-lg"` between sibling `Card`s — never
`gap="sm"` or `gap="md"`, which collapse cards together. The `STACK_GAPS`
enumeration and exported `stack` appearance seam let a showcase or local
specialization use the same closed vocabulary without copying it.

SkipLink defaults to `#main-content` and the complete label “Skip to main
content”. It is visually hidden until keyboard focus, then becomes a token-
painted fixed control. Activating an in-page destination moves focus to it; the
document's real `<main id="main-content" tabindex="-1">` provides that target
without a router-specific URL. Native anchor attributes, a custom in-page
`href`, and caller-owned wording remain available.

```svelte
<script lang="ts">
  import { Container, SkipLink, Stack } from "@reddb-io/design-system/base";
</script>

<SkipLink />
<main id="main-content" tabindex="-1">
  <Container>
    <Stack gap="layout-md">
      <h1>Deployment</h1>
      <p>Bounded content in token-backed vertical flow.</p>
    </Stack>
  </Container>
</main>
```

## List, ListContainer, DescriptionList, and GridList

List owns native unordered or ordered collection semantics while its `sm`,
`md`, and `lg` gaps remain live Density roles. Items and their content stay
with the consumer, so native links and controls keep document focus order.

ListContainer composes the canonical Card contract around caller-owned list
content. It forwards Card's header, edge, and inset choices rather than
creating a second surface vocabulary. GridList similarly composes List, adding
only a one-to-four-column responsive arrangement; it never replaces the
underlying `<ul>` semantics.

DescriptionList accepts term/detail entries and renders one valid `<dt>` and
`<dd>` pair for each, with subtle row dividers enabled by default
(`dividers={true}`), muted labels, foreground values, and Density-owned row
rhythm. Terms and details can be strings or caller-owned snippets, so business
content stays local while pairing cannot drift. Put card-level actions in
`Card`'s `footer` (or `headerActions`) rather than appending buttons below a
`DescriptionList` inside the Card body. All four structures select no Theme,
Color Scheme, Contrast, or active Density value.

```svelte
<script lang="ts">
  import {
    DescriptionList,
    GridList,
    List,
    ListContainer,
  } from "@reddb-io/design-system/base";

  const details = [
    { term: "Region", detail: "South America" },
    { term: "Owner", detail: "Platform team" },
  ];
</script>

<ListContainer title="Deployments">
  <List aria-label="Recent deployments"><li>Production</li></List>
</ListContainer>
<DescriptionList aria-label="Service details" items={details} />
<GridList columns={2} aria-label="Projects"><li>Design system</li></GridList>
```

## Calendar and RangeCalendar

Calendar is the canonical single-date grid used by later date fields and
pickers. RangeCalendar is its inclusive-range counterpart. Both compose Bits
UI's localized month model, roving date focus, arrow-key navigation, disabled
date handling, and polite selection announcements with canonical Base Button
month controls and one exported `calendar` appearance seam.

Selected dates expose `aria-selected` in addition to their visible treatment.
Range starts, middles, and ends also have distinct geometry, while the complete
range is announced in words. All geometry uses live Density roles; neither
component selects Theme, Color Scheme, or Density. Callers own locale, date
constraints, selected values, page arrangement, and business content.

```svelte
<script lang="ts">
  import { Calendar, RangeCalendar } from "@reddb-io/design-system/base";
</script>

<Calendar label="Deployment date" bind:value={deploymentDate} />
<RangeCalendar label="Deployment window" bind:value={deploymentWindow} minDays={2} />
```

## Card, Divider, and AspectRatio

Card is the universal bounded surface. Its optional header, body, and footer
share one `variant` and one `padding` selection, so their edges and insets
cannot drift apart. The `sm` and `md` paddings name live Density roles in every
section; nested scopes re-resolve them without a Card prop or attribute naming
the active stop. Header and footer markup is omitted when its content is absent.
The optional `busy` contract retains current content, publishes `aria-busy`,
and adds the canonical LoadingIndicator with caller-owned waiting language.

Divider renders the separator role together with its horizontal or vertical
`aria-orientation`. It is not a keyboard stop: callers get a perceivable
structural boundary without introducing an inert tab target. Its muted rule is
painted by the surrounding Theme and Color Scheme.

AspectRatio accepts any numeric width-to-height ratio, defaulting to 16:9. It
sets only the structural `aspect-ratio` property and lets caller-owned media,
links, and controls keep their native content and focus behavior. It selects no
Theme, Color Scheme, Contrast, or Density value.

```svelte
<script lang="ts">
  import { AspectRatio, Card, Divider } from "@reddb-io/design-system/base";
</script>

<Card title="Deployment" description="Healthy in sa-east-1">
  <AspectRatio ratio={4 / 3}>
    <img src={preview} alt="Deployment topology" />
  </AspectRatio>
  <Divider />
  <a href="/deployments/primary">Open deployment</a>
</Card>
```

## BrowserMockup, PhoneMockup, and WindowMockup

The three mockups are presentation containers for caller-owned content.
BrowserMockup adds a display-only address bar, PhoneMockup adds a decorative
phone body, and WindowMockup adds a display-only title bar. Each composes the
canonical AspectRatio boundary, exposes an overridable viewport ratio, and
leaves screenshots, live embeds, code samples, links, controls, accessible
names, and business language with the consumer.

Only the chrome is `aria-hidden`. The frame itself is presentational rather
than a landmark, control, or link, so content inside keeps its native role,
name, document order, and keyboard behavior. Fake addresses and titles are
plain text inside hidden chrome and can never be mistaken for real controls.

Their exported `browserMockup`, `phoneMockup`, and `windowMockup` appearance
seams use semantic colours and live Density roles. None selects Theme, Color
Scheme, Contrast, or Density, including inside a nested appearance scope.

```svelte
<script lang="ts">
  import { BrowserMockup, PhoneMockup, WindowMockup } from "@reddb-io/design-system/base";
</script>

<BrowserMockup address="https://example.test/deployments">
  <article aria-label="Deployment preview">...</article>
</BrowserMockup>

<PhoneMockup>
  <nav aria-label="Deployment queue">...</nav>
</PhoneMockup>

<WindowMockup title="Build output">
  <pre><code>pnpm test</code></pre>
</WindowMockup>
```

## ContentMask

ContentMask clips arbitrary caller-owned content to one named shape while
leaving that content's semantics, accessible name, native attributes, and
interaction intact. The neutral wrapper adds no role, accessible name, keyboard
stop, colour, radius, or Density selection. A masked image therefore keeps its
own alternative text, while a masked Button remains focusable and operable
inside the hit region established by the clip.

The complete `CONTENT_MASK_SHAPES` contract is `squircle`, `heart`, `hexagon`,
`hexagon-2`, `decagon`, `pentagon`, `diamond`, `square`, `circle`, `star`,
`star-2`, `triangle`, `triangle-2`, `triangle-3`, `triangle-4`, `half-1`, and
`half-2`. The last two expose the daisyUI half-mask modifiers as first- and
second-half clips. `CONTENT_MASK_CLIP_PATHS` publishes the corresponding
structural geometry, and `contentMask` is the optional class Extension Seam.
Page arrangement, dimensions, content, and every appearance axis remain local
to the consumer.

```svelte
<script lang="ts">
  import { Button, ContentMask } from "@reddb-io/design-system/base";
</script>

<ContentMask shape="circle" class="size-32">
  <img src={portrait} alt="Ada Lovelace" />
</ContentMask>

<ContentMask shape="diamond" class="size-32">
  <Button class="size-full">Open profile</Button>
</ContentMask>
```

## Label, Fieldset, Form, and controls

Label is the native naming primitive. Its `for` association and caller-owned
content reach a real `<label>`, so activating the label focuses or activates
the bound control. Field composes this same Label contract while adding help,
error, and required associations around one control.

Fieldset renders a real `<fieldset>` with a required visible `<legend>`. The
platform therefore keeps related controls exposed as one named group and
forwards the native disabled state to the group. Form is the native submission
boundary: action, method, validation, events, `FormData`, and imperative access
remain browser contracts. Fields, actions, business content, and page-specific
arrangement remain caller-owned.

```svelte
<Form action="/preferences" method="post">
  <Label for="display-name">Display name</Label>
  <Input id="display-name" name="displayName" />

  <Fieldset legend="Contact preferences">
    <Label><input name="notices" type="checkbox" value="email" /> Email notices</Label>
  </Fieldset>
</Form>
```

## Field, Input, Textarea, and Select

Field owns the accessible relationship around one control. It renders the
visible label, optional help and error text, a visible required marker, and
passes one typed `FieldControlProps` object to its child snippet. That object
contains the control id, native `required`, and the complete
`aria-describedby`, `aria-invalid`, and `aria-errormessage` associations. Help
and error remain associated together rather than one replacing the other.

Input is deliberately a native `<input>`, not a reduced facsimile. Identity,
type, autofill, value, native `size`, constraints, validity, events, and focus
behavior pass through. `value` is bindable, so `bind:value` works exactly as
it does on the element; checkbox, radio and file types keep their state where
the platform does (`bind:checked` on Checkbox and Switch, `bind:files` on
FileInput). A bindable `ref` is available when a consumer genuinely needs
imperative focus or selection. Field and Input are separate so the same
Field contract can wrap a consumer-owned control through the snippet seam, and
Input can stand alone when another accessible naming mechanism is appropriate.

Textarea extends the same native contract, including `bind:value`, to multiline entry. Its `rows`,
`cols`, wrapping, length constraints, validity, resize behavior, events, form
value, and focus remain the browser's. Select uses a native `<select>` for
server rendering, validation, reset and submitted values. After hydration it
opens a searchable picker. Callers still supply flat options or option and
optgroup children, including disabled choices and multiple values. The
`htmlSize` setting controls the native fallback before hydration.

```svelte
<script lang="ts">
  import { Field, Select, Textarea } from "@reddb-io/design-system/base";
</script>

<Field
  label="Deployment notes"
  help="Include the rollout and rollback plan."
  error={notesError}
  required
>
  {#snippet children(control)}
    <Textarea {...control} name="notes" rows={5} />
  {/snippet}
</Field>

<Field label="Region" required>
  {#snippet children(control)}
    <Select {...control} name="region">
      <option value="">Choose a region</option>
      <option value="sa-east-1">South America</option>
    </Select>
  {/snippet}
</Field>
```

The exported `label`, `field`, `fieldset`, `form`, `input`, `textarea`, and `select` variant functions are
the optional appearance Extension Seams. Their classes resolve through Theme,
Color Scheme, and Density roles, so the same markup renders throughout the
showcase's full appearance product without selecting an axis itself.

## SearchSelect

A closed selection control with search inside its Popover. Use it for choosing
from a long list; the existing Combobox remains the editable typeahead.
`multiple` changes the selected `value` from a string to a string array and
shows removable chips. The public types keep those two contracts distinct.

```svelte
<script lang="ts">
  import { SearchSelect, type SearchSelectOption } from "@reddb-io/design-system/base";
  const regions: readonly SearchSelectOption[] = [
    { value: "gru", label: "São Paulo", description: "Brazil", keywords: ["sa-east-1"] },
    { value: "fra", label: "Frankfurt", description: "Germany", keywords: ["eu-central-1"] },
  ];
  let region = $state("");
  let replicas = $state<string[]>([]);
</script>

<SearchSelect label="Primary region" options={regions} name="region" bind:value={region} required />
<SearchSelect multiple label="Replica regions" options={regions} name="replicas" bind:value={replicas} />
```

Select and SearchSelect match every query term against labels, descriptions and
keywords without case or accent sensitivity. Exact matches rank ahead of a
one-edit match on words with at least four characters. Disabled choices stay
visible. Pass `searchOptions(query, signal)` to use API results directly. It
receives the trimmed query and an AbortSignal. The picker debounces typing,
reports loading or failure, and retains selected results across searches.
Reopening starts with the complete list, and multiple selection retains earlier
choices across searches. `searchPlaceholder`, `emptyText`, `requiredMessage`
and the collapsed `placeholder` are caller-owned copy seams.

Native select controls preserve form submission, required validation, disabled
exclusion and reset even while the search popup is closed. The first invalid picker receives focus
on its visible trigger even when a later text field is invalid. Canceling
a reset preserves selections, including multiple values. Multiple values use
repeated form entries under the same `name`. Selection and Escape restore the
trigger's focus; Tab continues out of the picker. Clear and chip removal retain
focus on the trigger and announce the remaining selection. Field carries help
and validation relationships. `size` follows Input and Button, while
Theme, Color Scheme and Density remain inherited.

## Combobox

Combobox composes the same Field association used by native inputs with Bits
UI's active-descendant listbox behavior and the canonical Popover surface
appearance. The input retains keyboard focus while arrow keys highlight
options through `aria-activedescendant`; typing narrows caller-owned option
labels without discarding the typed text. Choosing an option replaces that
text with its visible label and submits its value through the caller's form.
Editing a label clears the previous selection. An unconfirmed query submits
an empty value, and a required field blocks submission on its visible input.
Remote lookups expose `aria-busy` while waiting for suggestions. Reset restores
the initial query and option together, unless a listener cancels the reset.

The component owns no business catalogue: callers pass `{ value, label,
disabled? }` options. Its visible label, help, error, required state, selected
value, current input text, and open state remain controllable. Selection is
announced in text as well as color. Collision handling comes from the anchored
overlay behavior, while `combobox`, `input`, and `popover` remain optional
appearance Extension Seams. Theme, Color Scheme, Contrast, and Density stay
outside the component API and continue to resolve from the nearest scope.

```svelte
<script lang="ts">
  import { Combobox } from "@reddb-io/design-system/base";

  const regions = [
    { value: "us-east-1", label: "North America" },
    { value: "sa-east-1", label: "South America" },
  ];
</script>

<Combobox
  label="Region"
  help="Type to narrow the available regions."
  name="region"
  options={regions}
  required
/>
```

## Checkbox, RadioGroup, and Switch

Checkbox and Switch compose the same canonical Field contract used by text
entry. Their required `label` is visible and targets a native checkbox, while
help, error, required, identity, form values, events, and imperative access
keep Field's associations and the browser's behavior. Switch fixes the native
control's role to `switch`; its moving thumb conveys checked state by position
as well as color.

RadioGroup composes the canonical Fieldset and Label contracts. A required
`legend` names the native fieldset, and one required `name` reaches every radio,
so the browser supplies exclusive selection, arrow-key behavior, validation,
and one submitted value. Callers own the option labels and values, including
whether an individual option is disabled, but cannot accidentally split the
group across different names.

```svelte
<Checkbox label="Share diagnostics" name="diagnostics" value="allowed" />

<RadioGroup
  legend="Release channel"
  name="channel"
  options={[
    { value: "stable", label: "Stable" },
    { value: "preview", label: "Preview" },
  ]}
  value="stable"
/>

<Switch label="Automatic updates" name="updates" value="automatic" />
```

The exported `checkbox`, `radioGroup`, and `switchControl` functions are their
optional token-only appearance seams. Density remains a live CSS-variable
lookup in nested scopes; none of the three controls selects Theme, Color
Scheme, or Density itself.

## Slider, Rating, ToggleButton, and ToggleGroup

Slider composes Field around a native range input. The browser retains its
numeric value, minimum, maximum, step, focus, arrow-key behavior, and submitted
form value. A visible output mirrors the current value; `formatValue` gives the
same wording to assistive technology through `aria-valuetext` when units or
domain wording matter.

Rating composes Fieldset and Label around one native radio name. Its visible
filled and empty marks make the selected count distinguishable without colour,
while the radios retain exclusive selection, focus, validation, and form
semantics. Page-specific rating meaning remains caller-owned.

ToggleButton composes the canonical Button and adds `aria-pressed`, a stable
`data-state`, and a bindable pressed value. ToggleGroup composes those buttons
inside a named Fieldset and uses roving focus with arrow, Home, and End keys.
The segmented row fits its options within the available width. ToggleGroup
and Tabs choose the first enabled option when their requested key is absent
or disabled. An empty string is a valid key. With no enabled options, no choice
is active and a named ToggleGroup submits no field. Disabling the whole group
preserves its visible selection and excludes it from submission.

Use a Switch for an on/off setting and a ToggleGroup for a short set of
exclusive choices. `overflow="wrap"` places each choice in a separate button
when space is tight. Pass an `optionContent` snippet (Svelte) or render
function (React) for icons or icons with text. Each option still needs a
descriptive `label`. Keep its visual content free of interactive elements.
In a locked `Form editMode="form"`, start a draft on Edit, preview the draft
and commit it in `onconfirm` / `onConfirm`. InlineEdit owns its own draft.
See [Host settings](../../apps/showcase/src/routes/examples/host-explorer/HostSettings.svelte).

```svelte
<Slider label="Deployment capacity" name="capacity" value={40} formatValue={(value) => `${value}%`} />
<Rating legend="Release confidence" name="confidence" value={3} />
<ToggleButton label="Pin deployment" bind:pressed={pinned} />
<ToggleGroup legend="Alignment" name="alignment" options={alignments} bind:value={alignment} />
```

The exported `slider`, `rating`, `toggleButton`, and `toggleGroup` functions are
optional appearance Extension Seams. Their spatial roles remain live under
nested Density scopes, and none of the four selects Theme, Color Scheme, or
Density for its consumer.

## FileInput, OneTimeCodeInput, and ControlGroup

FileInput composes Field and Input rather than defining a second naming or
entry contract. The browser still owns file selection, accepted types,
multiple selection, validation, focus, and change events. FileInput adds the
capability-specific guarantee the native control's browser-dependent chrome
cannot make consistently: selected filenames remain visible in the document
and are announced through a polite live region. Empty single and multiple
states remain explicit as “No file selected” and “No files selected”.

OneTimeCodeInput composes Fieldset and Input into a visibly named group of
one-character native entries. Typing advances focus; Backspace on an empty
segment, arrows, Home, and End move predictably; and a pasted alphanumeric code
is distributed from the active segment instead of being discarded. One hidden
native input carries the complete value into FormData, while every visible
segment retains its own required, invalid, help, and error associations.

ControlGroup owns only related-control arrangement. Its required label names a
native `role="group"`; its horizontal or vertical orientation never changes
the order or focus behavior of caller-owned children. Page-specific actions,
business labels, and compositions remain local to the consumer.

```svelte
<FileInput label="Upload evidence" name="evidence" accept=".pdf,image/*" />

<OneTimeCodeInput
  label="Verification code"
  name="verificationCode"
  length={6}
/>

<ControlGroup label="Record actions">
  <Button type="submit">Save</Button>
  <Button type="button" variant="secondary">Cancel</Button>
</ControlGroup>
```

The exported `fileInput`, `oneTimeCodeInput`, and `controlGroup` functions are
their optional appearance Extension Seams. Every spatial value resolves from
the active Density scope, and none of the components select Theme, Color
Scheme, or Density for the consumer.

## InputGroup

InputGroup joins one row of controls, such as an address bar: a leading
Select, the Input that takes the rest of the row and a trailing Button. Its
required label names a native `role="group"`. Every part keeps its own native
element, frame, focus and validation; the group provides the size (`xs`, `sm`,
`md` by default, or `lg`) and squares the corners where neighbours meet, so
the row stays level with a peer control of the same size. A Button stops at
`sm` and takes the field's height at `xs`.

```svelte
<InputGroup label="Request">
  <Select aria-label="Method" options={methods} value="GET" />
  <Input aria-label="URL" type="url" placeholder="https://" />
  <Button variant="primary" icon="send">Send</Button>
</InputGroup>
```

React takes the same children. In GPUI, `InputGroup::new(appearance, id,
label)` takes the parts by kind: `.addon(select_field)`, `.field(input)` and
`.action(button)`, with `.size(..)`. The exported `inputGroup` function is its
appearance Extension Seam, extending the shared Component Spec.

## NumberTicker

NumberTicker is a number inside a line of text: a query's row count, a
response's time or size. When `value` changes, it counts from the number on
screen to the new one on the settle spring, two settle times long and scaled
by the Density tempo. When the value moves again mid-count, it keeps its speed.
Calm, reduced motion, a hidden tab or an off-screen reading shows the new value
at once. The counting digits are paint only. Assistive technology reads the
final value, and the root `<data>` element carries the machine value.

`format` writes the number:
- `count` (the default) rounds it and groups the digits: "1,204".
- `duration` reads milliseconds: "38 ms", "<1 ms", "1.24 s".
- `bytes` reads a size in 1024 steps: "813 B", "1.5 KB", "12 MB".

`formatTickerValue(value, format)` writes the same text outside the component.
The number is set in tabular figures (the font's `tnum`), so every digit has
the same width and the reading doesn't jitter while it counts. `family` picks
the face: `code` (the default) sets the code family; `inherit` keeps the
surrounding text's, for a sans line such as "3 ms · 813 B". It takes the text
size and ink of the line around it.

```svelte
<Text role="code" ink="muted">
  200 OK · <NumberTicker value={elapsedMs} format="duration" /> ·
  <NumberTicker value={responseBytes} format="bytes" />
</Text>
```

React takes the same props. In GPUI, it's
`NumberTicker::new(appearance, id, value).format(NumberTickerFormat::Duration)`,
with `.family(NumberTickerFamily::Inherit)` for the surrounding family, and `format_ticker_value` writes the text. App's StatusBar draws a reading's
`value` with it.

## DateField and DateRangeField

DateField composes the canonical Field and Input contracts into year, month,
and day segments. Values use complete ISO `YYYY-MM-DD` form; impossible or
incomplete calendar dates never reach the named hidden form control. Complete
segment entry advances focus, and Left and Right arrows move predictably
between segments. The caller continues to own the visible label, help, error,
requirement, and form name while every segment inherits its Field associations.

DateRangeField composes two DateFields inside the canonical native Fieldset.
Its caller owns the group legend, both bound labels, help text, and inverted
range message. An end before its start is announced on the group and is not
published under the end form name; correcting the bound restores the normal
ordered pair. Calendar selection, page arrangement, and scheduling policy stay
outside this entry contract.

```svelte
<DateField label="Deployment date" name="deploymentDate" value="2026-08-20" required />

<DateRangeField
  label="Deployment window"
  startLabel="Starts"
  endLabel="Ends"
  startName="deploymentStart"
  endName="deploymentEnd"
  startValue="2026-08-10"
  endValue="2026-08-20"
/>
```

The exported `dateField` and `dateRangeField` functions are optional appearance
Extension Seams. They compose Field, Input, and Fieldset token roles, remain
Density-responsive, and select no appearance axis themselves.

## DatePicker and DateRangePicker

DatePicker composes the canonical DateField, Calendar, and Popover contracts
without creating a second date model. Typing a complete possible ISO date
selects the same day in the calendar; choosing a calendar day updates the
segmented field and its named form value before the Popover closes. The caller
owns labels, validation copy, availability rules, form naming, and initial
value.

DateRangePicker applies the same composition to DateRangeField and
RangeCalendar. A first calendar click publishes only a start and leaves the
Popover open; the complete ordered range closes it and publishes both bound
form values. The RangeCalendar continues to own roving focus and range
announcements, while Popover continues to own collision handling, Escape, and
focus return.

```svelte
<DatePicker
  label="Deployment date"
  calendarLabel="Deployment date calendar"
  name="deploymentDate"
  value="2026-08-20"
/>

<DateRangePicker
  label="Deployment window"
  startLabel="Starts"
  endLabel="Ends"
  calendarLabel="Deployment window calendar"
  startName="deploymentStart"
  endName="deploymentEnd"
  startValue="2026-08-20"
  endValue="2026-08-24"
/>
```

The optional `datePicker` and `dateRangePicker` appearance seams own only the
relationship between the composed contracts. Their geometry resolves through
Density tokens, and neither picker selects Theme, Color Scheme, or Density.

## TimeField and TimeRangeField

TimeField composes the canonical Field and Input contracts into hour and
minute segments. Values use complete 24-hour `HH:mm` form; impossible or
incomplete values never reach the named hidden form control. Two-digit entry
advances focus, and Left and Right arrows move predictably between segments.
The caller continues to own the visible label, help, error, requirement, and
form name while both segments inherit their Field associations.

TimeRangeField composes two TimeFields inside the canonical native Fieldset.
Its caller owns the group legend, both bound labels, help text, and inverted
range message. An end before its start is announced on the group and is not
published under the end form name; correcting the bound restores the normal
ordered pair. The component owns no scheduling policy or page arrangement.

```svelte
<TimeField label="Meeting time" name="meetingTime" value="09:45" required />

<TimeRangeField
  label="Support window"
  startLabel="Starts"
  endLabel="Ends"
  startName="supportStart"
  endName="supportEnd"
  startValue="09:00"
  endValue="17:00"
/>
```

The exported `timeField` and `timeRangeField` functions are optional
appearance Extension Seams. They compose Field, Input, and Fieldset token
roles, remain Density-responsive, and select no appearance axis themselves.

## Disclosure family

`Tabs`, `Accordion`, and `Disclosure` compose the canonical Base `Button`
with Bits UI's focus and expanded-state contracts. They own only the reusable
interaction: the consumer supplies stable item values, visible labels, and
snippet content, while page arrangement and business language remain local.

```svelte
<Tabs label="Deployment view" items={tabs} bind:value>
  {#snippet children({ value })}
    <DeploymentPanel panel={value} />
  {/snippet}
</Tabs>

<Accordion label="Release questions" items={questions} bind:value={openQuestions}>
  {#snippet children({ value })}
    <Answer question={value} />
  {/snippet}
</Accordion>

<Disclosure label="Advanced details">
  <DeploymentDetails />
</Disclosure>
```

Tabs accept an optional `actions` snippet (or React node) alongside the tablist. Actions stay outside its roving-focus sequence and can compose a Toolbar.

Tabs use automatic activation with roving focus: horizontal arrows, Home, and
End move both focus and selection, skipping disabled tabs. Accordion triggers
publish `aria-expanded` and their controlled region relationship; single mode
is the default and `multiple` opts into independent sections. Disclosure is
the one-section form of the same contract. The exported `tabs`, `accordion`,
and `disclosure` functions are the optional token-only appearance seams. None
of the three selects Theme, Color Scheme, or Density.
With `followHash`, Tabs also selects the panel containing a same-page fragment,
including nested tab sets, then focuses the exact linked target. Product links
remain ordinary anchors rather than page-local tab-control scripts.

When the selection moves, the active edge slides to the new tab on the motion
level's settle spring, and the new panel follows it in: it starts 8px toward the
side the edge moved, at 0.6 opacity, and settles in place. Only its paint moves
(transform and opacity), never its layout box. Tactile settles flush; Expressive
and Playful overshoot a little. A switch made mid-slide starts from what is
drawn, so quick switches never stack offsets or leave a panel half-faded. Calm
and reduced motion swap at once. GPUI draws the same motion.

## Avatar, MediaObject, and Carousel

Avatar is a named image boundary with a required visible text fallback. The
image is optional; when it is absent or fails, the fallback is already in the
same box. `sm`, `md`, and `lg` name Density-responsive control-height roles,
not fixed dimensions. The component supplies no Theme, Color Scheme, or
Density scope of its own.

MediaObject keeps caller-owned leading media and content in one generic
relationship. Its `media` snippet commonly composes Avatar, while headings,
metadata, actions, business language, and page arrangement remain local to the
consumer. Alignment and gap are independent, and every gap names a live
Density role.

Carousel is a labeled region of caller-owned slides. Previous and next are the
canonical Base Button, each slide exposes its position and label, and inactive
slides leave both the visual and keyboard flow. Automatic rotation is opt-in;
when enabled it always adds a pause/resume Button, uses a quiet live region
while moving, and stops when focus or hover enters caller content.

```svelte
<script lang="ts">
  import { Avatar, MediaObject } from "@reddb-io/design-system/base";
</script>

{#snippet portrait()}
  <Avatar name="Ada Lovelace" fallback="AL" />
{/snippet}

<MediaObject media={portrait}>
  <strong>Ada Lovelace</strong>
  <p>Caller-owned biography and actions.</p>
</MediaObject>
```

## Table

Table turns caller-owned column labels and row values into one native table.
Its visible caption names both the table and its responsive scroll region;
every column heading carries `scope="col"`, and the `rowHeader` column carries
`scope="row"`. The first column is the row header by default. Wide content
scrolls horizontally inside a focusable region, so overflow is reachable from
the keyboard instead of being clipped or silently extending the page.

The optional `cell` snippet keeps links, controls, formatting, and business
content local to the consumer while Table retains the native header
relationships. All spacing names Density roles and the component declares no
Theme, Color Scheme, or Density of its own.

```svelte
<script lang="ts">
  import { Table } from "@reddb-io/design-system/base";

  const columns = [
    { key: "node", header: "Node" },
    { key: "region", header: "Region" },
    { key: "latency", header: "Latency" },
  ];
  const rows = [
    { node: "db-01", region: "South America", latency: "24 ms" },
  ];
</script>

<Table caption="Cluster replicas" {columns} {rows} rowHeader="node" />
```

## Statistic, Countdown, and Timeline

Statistic composes the canonical DescriptionList term/detail relationship: its required label is
the term, and its `<data>` detail keeps the caller's scalar machine-readable even when
`formatValue` supplies a localized visible rendering. Optional supporting context remains caller
content. Statistic owns no dashboard grid, comparison period, trend meaning, or business metric.

Countdown is controlled through `remaining` whole seconds, so scheduling and the source of time
stay with the consumer. While running it uses the quiet timer role and a native `<time>` duration;
at zero it becomes one polite, atomic status containing the visible label and completion sentence.
Negative and non-finite inputs normalize to completion. `formatDuration` and
`normalizeRemaining` are exported as the shared behavior seam.

Timeline owns native ordered-list chronology and native machine-readable event times. Event titles
with destinations compose the canonical Link, while plain events add no keyboard stop. The caller
owns event wording, timestamps, destinations, and page arrangement.

```svelte
<script lang="ts">
  import { Countdown, Statistic, Timeline } from "@reddb-io/design-system/base";
</script>

<Statistic label="Queries" value={12840} description="Last 24 hours" />
<Countdown label="Deployment window" remaining={65} />
<Timeline
  label="Deployment history"
  items={[
    { id: "queued", title: "Queued", datetime: "2026-08-08T19:00:00Z", time: "19:00" },
  ]}
/>
```

## Progress, RadialProgress, Meter, LoadingIndicator, and Skeleton

Progress and RadialProgress share one exported range-normalization contract.
A finite value produces matching visual length, `aria-valuenow`, and value
text; omitting it produces an indeterminate progressbar with no invented
current value. RadialProgress adds a visible number to its arc, so current
state is never carried by color alone. `Progress` can opt into a visible
`summary` that repeats its accessible label and normalized value beside the
track without creating a second accessibility owner.

Meter represents a bounded scalar rather than work in flight. It exposes the
meter role and normalized range while drawing both a textual value and a fill
length. Its label and value language remain caller-owned.

LoadingIndicator is the canonical standalone waiting status. Its sentence is
always in the accessibility tree, its spinner is decorative, and the region
announces a polite busy state. Rotation is gated by the platform motion
preference. The Application Kit's former `LoadingState` duplicate has been
retired; every consumer receives this Base contract instead.

Skeleton offers twenty-one placeholder shapes for basic geometry, tables, metrics,
charts, content and detail pages (see Loading silhouettes above), while leaving
their arrangement and final dimensions to the consumer. It is decorative by default;
a caller may give it a label when the placeholder itself owns the polite busy
announcement. Its pulse is motion-safe and its rectangle height remains a live
Density role.

```svelte
<script lang="ts">
  import {
    LoadingIndicator,
    Meter,
    Progress,
    RadialProgress,
    Skeleton,
  } from "@reddb-io/design-system/base";
</script>

<Progress value={72} label="Deployment progress" summary />
<RadialProgress value={64} label="Indexing progress" />
<Meter value={3} max={5} label="Cluster capacity" />
<LoadingIndicator label="Loading nodes…" />
<Skeleton shape="rectangle" label="Loading node summary" />
```

## The Logo

The Brand owns the Mark; the DS owns the component that places it.
So the Logo does four things and improvises at none of them.

**It selects.** `layout` is `horizontal`, `stacked` or `icon`; `on` is `light`
or `dark` and names the **surface behind the Mark**, not the Theme — a dark
hero on a light marketing page is `on="dark"`. Unset, `on` defaults from the
active Color Scheme, read off `data-color-scheme`. It reacts when that root
attribute changes, so persistent navigation swaps between the approved color
and inverse Marks without coupling contrast to the directional Theme. With no
document — a server render — it reads as `light`. A local surface that differs
from the document still says so explicitly with `on`.

**It refuses.** When the pinned Assets release ships no Mark for the pair asked
for — today the icon on dark — the Logo throws, naming the gap and the release.
It never falls back to the other surface's drawing and never recolors one:
both are licence violations, so neither has a code path. The message is the
first draft of the Brand proposal that fixes it.

**It holds the clearspace.** 25% of the symbol's height, inside the component's
own box, with no opt-out prop. `size` is the symbol's height in CSS pixels —
the symbol is the same drawing in every layout, so one number means the same
thing across all three — and the rendered box is larger by the clearspace on
every side. Below `MINIMUM_SYMBOL_PX` is an error, not a smaller Logo.

**It links, when asked.** With an `href` it becomes a real `<a>` carrying an
`aria-label`, and the focus ring is drawn on the box — which already includes
the clearspace, so the ring falls outside it by construction. Without one it is
the pure Mark: a footer, a chatbot avatar.

When `on` is omitted, the Logo observes the root Color Scheme attribute. An
explicit `on` remains static and needs no observation.

### The Marks

`src/marks/*.svg` are the pinned release's bytes, vendored **inside** `src`
because that is the whole of what a consumer receives. They are copies of
`vendor/brand/marks/`, and `test/marks.test.ts` re-hashes them against the same
`brand.lock.json` digests `scripts/producer` checks — one pinned release, two
places it has to hold, never two pins. The Logo reaches a Mark by importing the
file, so the drawing stays opaque bytes the whole way through and "reproduced
unaltered" is a property of how the component works rather than a rule someone
has to follow.

## The anti-hardcode lint

Every colour and radius a Kit wears must name a token the Themes reassign, and
every spatial value the Density axis ships a role for must name that role. The
rule arrived here the way this README said it would: by **extracting** the
application Kit's linter into `@reddb-io/kit-lint`, which both Kits now run.
What is this Kit's own is `tools/lint-cli.ts` and the files it hands over —
which are its `.svelte` and `.ts` source, and never a Mark, whose colours are
the Brand's drawing rather than a Kit hardcoding one.

```
pnpm --filter kit-base lint
```

## Consuming it

For native React, see the [React implementation](react/README.md). Its initial
coverage is twelve components; Svelte remains the default Sync framework.

Same as any Kit: `ds-sync` lands it as vendorable Svelte 5 source at a pinned
DS release, inside the one package it assembles
(`scripts/producer/README.md`), where this Kit is the `./base` subpath:

```ts
import {
  Accordion,
  Alert,
  AlertDialog,
  Button,
  ControlGroup,
  DateField,
  DateRangeField,
  Dialog,
  Disclosure,
  Drawer,
  Field,
  Fieldset,
  FileInput,
  Form,
  Input,
  Label,
  Logo,
  OneTimeCodeInput,
  Select,
  Tabs,
  Textarea,
  TimeField,
  TimeRangeField,
  Tooltip,
  alert,
  accordion,
  alertDialog,
  alertDialogActions,
  button,
  controlGroup,
  dateField,
  dateRangeField,
  dialog,
  disclosure,
  drawer,
  field,
  fieldset,
  fileInput,
  form,
  input,
  label,
  oneTimeCodeInput,
  select,
  tabs,
  textarea,
  timeField,
  timeRangeField,
  tooltip,
  type AlertFeedbackRole,
  type ButtonVariant,
  type ControlGroupOrientation,
  type FieldControlProps,
} from "@reddb-io/design-system/base";
```

The difference is only that no consumer has to ask for it.

## Commands

```
pnpm --filter kit-base test    # public behavior, accessibility, routing, Marks, and consumer checks
pnpm --filter kit-base check   # consumer svelte-check over the Kit's source, strict tsconfig
pnpm --filter kit-base lint    # every colour and radius names a token the Themes reassign
pnpm --filter kit-base build   # stage the vendorable source into dist/ for the release bundle
```

### The consumer check

A Kit ships as source, so the compiler that judges it is the consumer's, and
`tsconfig.consumer.json` is that compiler with no DS config behind it. It adds
one thing the application Kit's does not — `types: ["vite/client"]` — and that
is the point: the Logo imports its Mark, and a consumer's own bundler is what
declares `*.svg`. This Kit ships no such declaration (`types/marks.d.ts` stays
outside `src/`), because a wildcard ambient module can only be declared once in
a program and a second copy would fail a consumer's build in a file they never
wrote. `test/consumer-check.test.ts` runs the check on every `test`, so that
cannot regress unnoticed.

## Minimum configuration

Button defaults to secondary emphasis; the leading action selects `variant="primary"`. Stack spaces blocks with `layout-md` by default; use a component gap for small internal groups and `gap="none"` for contiguous content. Card owns the layout-sm rhythm between body blocks. These defaults inherit the selected Theme, Color Scheme and Density. Controls consume pointer-aware editable text, so touch entry is at least 16px without per-component touch overrides. See the first specimens in the showcase.

### Inline measurements

`Meter layout="inline" labelHidden` places its track beside the reading for table cells. The label remains its accessible name; the caller supplies the metric and threshold tone. The default stacked layout is unchanged.

`ScrollArea variant="plain"` embeds a named, keyboard-scrollable region in an existing panel without adding another frame or inset. The default `outline` remains appropriate for standalone regions.

### Inline editing

`InlineEdit` composes canonical Input and Button around a visible field label.
`bind:value` is the committed text; keystrokes stay in an independent draft until
Save or Enter succeeds. Escape or Cancel discards the draft and returns focus to
the edit action. An externally updated value does not overwrite an open draft.

```svelte
<InlineEdit label="Project name" bind:value={name}
  validate={value => value.trim().length < 3 ? "Use at least three characters." : undefined}
  onconfirm={value => persistName(value)} />
```

The application owns validation and persistence. A rejected `onconfirm` retains the
draft with an announced `saveErrorMessage`, and a pending save prevents duplicate
submission. `onvaluechange` follows successful persistence. `editing` is bindable;
its paired callback is `oneditingchange`. Data fetching and router interception
remain outside this component. The native form and input need no popup focus
manager. See `/kit/inline-edit` for validation, retry and disabled examples.

## Carousel rendering seam

`viewport` is an optional `Snippet<[CarouselViewportContext]>` that replaces only
slide drawing. It receives `slides`, the clamped `active` index, `playing` and
`firstIndex`. Base retains previous/next controls, position, rotation and pausing
on focus or pointer interaction. The custom renderer must provide named slide
groups, exclude inactive content from focus and accessibility, honor Image
priority and carry its own reduced-motion presentation. Marketing's
`PerspectiveCarousel` is the canonical example of this seam.

## Operational presentation

`Progress` and `Meter` accept optional `segments` and `segmentColumns`. Divisions
are decorative and capped at 128 rendered cells; exact range/value semantics and
fractional fill remain intact. Omit segments for the continuous default.
Indeterminate Progress retains its normal representation.

`Statistic animate` gives paint-only update feedback; it does not interpolate the
semantic value or announce intermediate numbers. `Transfer` takes `fromId`,
`toId` and a changing `trigger` after the application has committed state. Both
anchors remain application-owned; the decorative clone is inert, interruptible
and removed under reduced motion, navigation, cancellation or unmount.

### Saved values and explicit editing

Use `InlineEdit` with `presentation="input"` for a committed value loaded from
an API, file or other application-owned source. The read view is selectable HTML text, without a textbox, border or input focus stop.
Only activating Edit mounts the native input. `sourceLabel` describes
provenance; `savedLabel` defaults to `Saved`. Neither infers network state.

`editVisibility="hover"` is optional: focus also reveals Edit, and touch always
shows it. Save validates and awaits `onconfirm` (Svelte) or `onConfirm` (React)
before committing. A rejected save retains the draft and announces the error;
Escape or Cancel restores the committed value and returns focus to Edit.
Pass an optional `icon` glyph (for example Phone) and `inputType="tel"` for a saved
telephone number. The glyph stays decorative in both states; passwords remain
masked in the read view.
With `saveOnBlur`, a select trigger and its searchable popup act as a single
editor. Escape in the popup returns to the trigger. Leaving the whole editor
saves a changed draft or closes an unchanged one, and focus stays on the next
control. Failed background saves retain the draft and show an error in place.
An unsuccessful Clear also preserves the unsaved text.

For a select editor, disabled and removed choices cannot be saved, even in
an optional field. An empty optional field remains valid. `unavailableMessage`
replaces unknown or disabled values in read mode and identifies them on save.
The editor retains the draft so a valid replacement can be chosen. Supply
`emptyLabel`, `searchPlaceholder` and `emptyText` for the empty trigger, search
hint and no-results message. Option keywords work the same way as in `Select`.

Standalone InlineEdit owns its edit form. Inside the Base Form, the default
field mode isolates each editor from the parent submit and validation cycle.
Use `editMode="form"` to validate and commit all drafts together. Batch saves
show all editor errors and focus the first invalid field before checking
native constraints, unless native validation was explicitly disabled.
Pass `formatEditStatus` to localize the batch status for zero, one or multiple
changed fields. A plain HTML
form does not provide this context, so keep standalone editors outside it.

With `presentation="field"`, an empty or whitespace-only value shows the
supplied `emptyLabel` and a subtle pencil. The closed button exposes that text
to assistive technology and omits the unit suffix until a value is present.
Open it with Enter or Space. Enter saves a single-line draft, Ctrl/Cmd+Enter
saves a multiline draft, and Escape discards changes. A failed save keeps
the draft available for correction. The pencil and action icons use Base Icon
dimensions, including when the consumer does not load Tailwind's default theme.

```svelte
<InlineEdit label="Project name" presentation="input" sourceLabel="Configuration API"
  bind:value={projectName} onconfirm={saveProjectName} />
```

```tsx
<InlineEdit label="Project name" presentation="input" sourceLabel="Configuration API"
  value={projectName} onValueChange={setProjectName} onConfirm={saveProjectName} />
```

### Renderer-free extension seams

Import visual recipes from `@reddb-io/design-system/base/recipes`, never from a
component barrel when implementing portable styling. This seam has no React,
Svelte, behavior adapter or chart-engine dependency. Each other Kit exposes its
own `/recipes` seam as well; Sync preserves it in source and compiled delivery.

A host shell that handles Escape must yield events from a modal:

```ts
import { isEventFromModal } from "@reddb-io/design-system/base/interaction";
function onKeyDown(event: KeyboardEvent) {
  if (event.defaultPrevented || isEventFromModal(event)) return;
  if (event.key === "Escape") closeHost();
}
```

Pass `event.nativeEvent` from a React event handler. This permits managed popups
to consume Escape before the Dialog, and the Dialog before the host. The modal
retains native focus containment and restores its trigger on close.

## International phone entry

`PhoneInput` uses country metadata to format national numbers while editing.
The country picker shows flags and calling codes, and searches localized names,
English names, ISO codes and DDIs. `locale` controls country names; it never
infers location. Set `defaultCountry` explicitly (the fallback is `US`) and
optionally restrict `countries`. International paste infers the actual country;
a pasted number outside the allowlist is retained but blocks submission.

`value`, `defaultValue`, `onvaluechange` (Svelte), `onValueChange` (React) and
the single named `FormData` entry use an **unmasked international string**,
for example `+5511999991234`. The plus sign is retained; spaces, parentheses,
hyphens and national trunk prefixes are removed. Draft values can be incomplete;
native form validation blocks incomplete/unsupported numbers, and `required`
blocks empty values. Length/structure checks do not verify number ownership.
`help`, `error`, `disabled`, `form`, reset and `size` retain native field
semantics. Disabled values are omitted.

Use `presentation="text"` and optional `sourceLabel` for selectable saved HTML
text. The application owns Edit/Save/Cancel and persistence, switching to
`presentation="input"` for a draft. See `/kit/phone-input` and
`/examples/phone-forms` for both flavors and actual form payloads.

Import `PhoneInput` from the canonical Base Kit. Its pinned
`libphonenumber-js/min` engine and metadata are component-scoped; unrelated
components retain their tree-shaking boundary. Flags need no image bundle or
external requests. Sync selects `framework: "react"` or `"svelte"`.

## Protected values

`SecretValue` presents a named sensitive value as selectable text, masked by
default with a fixed-length visual marker. Set `revealable` only after the
application has authorized the action. `onrevealedchange(true, "control")`
requests retrieval; supply `value` and `revealed` only after that succeeds.
Loading and caller-safe errors remain application-owned.

The shared exposure controller expires after `hideAfter` milliseconds (30000 by
default; zero explicitly disables expiry), without extending the deadline on
ordinary refreshes. Hiding, permission loss, replacement values and hidden
documents remove plaintext from the rendered DOM. Handle false callbacks by
clearing the supplied value as well. The component stores no credentials and
provides no access control; masking does not make client-held plaintext secret.
See `/kit/secret-value` and `/examples/operations-workbench` for both flavors.

`RadialProgress` also accepts relative ring `thickness`, optional pixel `diameter`,
a token-name `color`, and a custom `center` snippet/render function receiving
`{ value, percent, determinate }`. Its original defaults and progressbar semantics
remain intact. `RadialContent` supplies a reusable noninteractive center with
`avatar`, `title`, `value` and `description`; allow sufficient diameter for all
content. Countdowns supply remaining values from the application; the component
creates no timers. Omitted values remain indeterminate and honor reduced motion.

## Interface illustrations and zero states

`StateIllustration` renders transparent, passive SVG artwork. Twenty-eight scenes and twelve compact object compositions cover empty search, empty collections/projects/data, missing pages,
restricted access, lost/restored connections, expired sessions, upload/download,
processing, completion, capacity, maintenance and invitations. They share native
Svelte/React geometry and use Theme colour roles without fonts, bitmap images,
remote resources or animation.

Import individual assets to retain tree shaking:

```svelte
<script lang="ts">
  import { Button, EmptyState, StateIllustration } from "@reddb-io/design-system/base";
  import { projectEmpty } from "@reddb-io/design-system/base/illustrations";
</script>
<EmptyState title="No projects yet" description="Create your first project.">
  {#snippet media()}<StateIllustration art={projectEmpty} size="sm" />{/snippet}
  {#snippet actions()}<Button href="/projects/new">Create project</Button>{/snippet}
</EmptyState>
```

```tsx
import { Button, EmptyState, StateIllustration } from "@reddb-io/design-system/base";
import { projectEmpty } from "@reddb-io/design-system/base/illustrations";

<EmptyState title="No projects yet" description="Create your first project."
  media={<StateIllustration art={projectEmpty} size="sm" />}
  actions={<Button href="/projects/new">Create project</Button>} />;
```

The default `size="md"`, plus `sm` and `lg`, follows Density. `size="full"`
uses its parent's width and all sizes preserve the 480:300 aspect ratio.
`accent` accepts a DS ColorToken, for example `"--reddb-color-feedback-success-fill"`. Artwork is decorative
by default, appropriate beside explanatory copy. Use `decorative={false}` and a
localized `label` only when the artwork itself conveys information.

`illustrationSvg(projectEmpty)` returns standalone SVG source without a framework.
It keeps semantic CSS variables and system-colour fallbacks; serve it inline with
the DS styles to retain theming. For an independent image file with fixed colours,
use the Showcase gallery's **Download SVG**, which resolves the current appearance
into the downloaded file. Original generated files live in `src/illustrations/`.
They are interface artwork owned by the Kit, distinct from Brand Marks and fonts.

For selective Sync, include `"base": ["StateIllustration", "EmptyState", "Button"]`
and `"base/illustrations": ["projectEmpty"]` in `distribution.include`.
Do not import `STATE_ILLUSTRATIONS` into ordinary pages: it intentionally retains
the complete catalogue. `pnpm --filter kit-base illustrations` regenerates the
assets; `illustrations:check` verifies them without changing files.

See `/kit/state-illustration` for the gallery and `/examples/zero-states` for
working first-project and filtered-search states in both native implementations.

### Document and workflow artwork

The following exports each have a scene and an independently importable compact
composition. Compact artwork removes surrounding marks, shadows and context,
keeping the main object clear at smaller display sizes. It is a different
composition; `size` continues to control Density-responsive display bounds.

| Meaning | Scene export | Compact export |
| --- | --- | --- |
| First draft | `documentDraft` | `documentDraftCompact` |
| Review | `documentReview` | `documentReviewCompact` |
| Approval | `documentApproved` | `documentApprovedCompact` |
| History and restoration | `documentHistory` | `documentHistoryCompact` |
| First teammate | `teamEmpty` | `teamEmptyCompact` |
| Completed inbox | `inboxClear` | `inboxClearCompact` |
| No unread notifications | `notificationsQuiet` | `notificationsQuietCompact` |
| First integration | `integrationEmpty` | `integrationEmptyCompact` |
| Empty table | `tableEmpty` | `tableEmptyCompact` |
| Empty graph | `graphEmpty` | `graphEmptyCompact` |
| Empty queue | `queueEmpty` | `queueEmptyCompact` |
| Empty document collection | `documentCollectionEmpty` | `documentCollectionEmptyCompact` |

All exports come from `/base/illustrations`. For example,
`<StateIllustration art={inboxClearCompact} size="sm" />` composes with EmptyState
in either framework. Select only `inboxClearCompact` in `distribution.include`
to omit the scene and the other artwork from source or compiled Sync.

Choose the illustration by the reason for the state: first content needs a
creation action, empty search needs a filter recovery, and completed work needs
confirmation plus a way to review history. An inbox with a check means the work
is complete; it should not replace an illustration for missing initial content.
The gallery compares scene/compact compositions and downloads the selected one.

`Tabs` can also place a `leading` snippet (React: `leading` node) before its
 tablist, outside the arrow-key navigation, for controls such as a panel title.

### Voice input and audio feedback

`VoiceInput` is a controlled microphone button. Supply `recording` and respond to
`onrecordingchange` (`onRecordingChange` in React); only set recording after the
application has actually started capture. `value` is a linear level from 0 to 1.
The compact indicator is decorative inside the accessible pressed-state button.

`AudioMeter` displays the current level as a segmented scale or, with
`mode="waveform"`, the host's oldest-to-newest signed samples in the range -1 to
1. The host determines the sampling rate and duration, for example the last
second; the component does not collect audio, request permission, or own a timer.
Values are clamped and non-finite values become silence. These are linear values,
not calibrated dB measurements. The meter exposes its current level without a
live announcement for every frame.

```svelte
<VoiceInput {recording} value={level} onrecordingchange={requestRecordingChange} />
<AudioMeter value={level} label="Microphone" />
<AudioMeter value={level} mode="waveform" samples={lastSecond} label="Microphone waveform" />
```

## Slides

`Deck` holds a named run of slides (`label`) in reading order. The space
between slides follows Density. Each slide sits in a `SlideFrame`: a named 16:9
canvas that scales with the frame's own width and keeps a safe title area under
either Theme. The slide layouts all take `number`/`total` for the slide counter
and a `surface`:

| Component | Required | Sets |
|---|---|---|
| `TitleSlide` | `title` | The opening slide: eyebrow, display title, subtitle and presenter line. |
| `SectionSlide` | `title` | A divider naming the next part, in the display role, with an optional `summary`. |
| `BulletsSlide` | `title`, `items` | Points as a native list, one idea per line in the heading role. |
| `FigureSlide` | `title`, `figure` | One caller-owned figure (a Data chart, a diagram, an image) in the height left under the title. |
| `TwoColumnSlide` | `title`, `start`, `end` | Two caller-owned columns side by side, in reading order. |
| `QuoteSlide` | `quote`, `attribution` | A pull quote as a native blockquote filling the slide. |

## Reading primitives

- `Eyebrow` is the uppercase micro-label above a heading. The Theme's eyebrow
  role sets its size and tracking, in muted ink. `as` chooses the element.
- `Prose` styles rendered CommonMark and GFM on the Theme's type roles:
  underlined ink links, visible list markers, and a reading `measure` named by
  the DS. It renders no markdown itself.
- `ProseHtml` is Prose for a Markdown renderer's output, passed as an `html`
  string. It highlights the fenced code (`<pre><code class="language-sql">`) and
  does not sanitise the string. It carries the highlighter, so keep `Prose` for
  a document written as elements. For a build step or your own renderer,
  `highlightCodeHtml(html)` does the same to any HTML string. These blocks have
  no copy button; use CodeBlock where one is needed.
- `MathExpression` frames inline or `display` mathematics for an engine the
  consumer chooses. It is responsive, and `label` names it for assistive
  technology.
- `Reveal` brings content in on scroll, with a configurable `direction` and
  `delay`. Reduced motion removes the positional travel.
- `Icon` draws a lucide glyph (`icon`). Its size follows local Density, or the
  adjacent label with `size="text"`. `color` names a semantic Theme role.

### Highlight, Blockquote and Callout

Pick the smallest unit that carries the meaning. Use `Highlight` for a phrase,
`Blockquote` for someone else's words and `Callout` for advice from the author.
The examples on **Prose**, **Highlight**, **Blockquote** and **Callout** in the
showcase include the three framework implementations.

Both web flavors import these components from `@reddb-io/design-system/base`.
The same markup works in a Svelte template and a React return expression.

```jsx
<Prose as="article">
  <h2>Before you restore</h2>
  <p>First, <Highlight>confirm the destination region</Highlight>.</p>
  <p>The search matched <Highlight variant="mark">São Paulo</Highlight> twice.</p>
  <Callout tone="success" title="Check the park">
    <p>Find <code>red-sa-east-oci-01</code> under <code>red-sa-east</code>.</p>
  </Callout>
  <Blockquote attribution="Platform team · Sample review" tone="info">
    We restored the backup in isolation before switching traffic.
  </Blockquote>
  <Callout collapsible filled={false} title="Why a separate copy?">
    The original remains available while you compare records.
  </Callout>
  <p>Deleting this copy <Highlight variant="strong" tone="danger">permanently removes its data</Highlight>.</p>
</Prose>
```

- `Highlight` inherits the surrounding type size. The default underline draws
  attention to an instruction. Use `mark` for a search match and `strong` for
  importance. Bold is neutral by default. All three accept a semantic `tone`.
  Keep the consequence in the words so it survives printing without color.
- `Blockquote` puts its rule on the leading edge. `cite` carries the source URL
  on the quotation. Use `attribution` to show the credit underneath it.
- `Callout` keeps its body visible by default. Set `icon`, `rule` or `filled`
  to false independently. Set `title` to localize the heading. Reserve
  `collapsible` for optional detail and keep essential warnings open.
  Leave `open` unset for local state. Use `bind:open` in Svelte or
  `open={open} onOpenChange={setOpen}` in React to control it.
  Use `Alert` for live feedback about an action.

#### Mapping Markdown

`Prose` styles rendered markup, including bare `blockquote` and `mark`.
For a renderer that recognizes GitHub-style alerts, map the parsed kind to
`Callout` and render the remaining children as its body. Keep ordinary
quotations intact. The application owns parsing and sanitization.

| Marker | Tone | Default heading | Example |
| --- | --- | --- | --- |
| `[!NOTE]` | neutral | Note | Restore times vary with backup size. |
| `[!TIP]` | success | Tip | Compare the full park identifier. |
| `[!IMPORTANT]` | info | Important | Use a separate database. |
| `[!WARNING]` | warning | Warning | Two copies can increase storage costs. |
| `[!CAUTION]` | danger | Caution | Deleting the copy discards its changes. |

See the [Rust example](../../native/gpui/README.md#texto-de-documentação) for the same composition.

## Navigation and notifications

- `NavigationScope` is an injectable navigation seam. Every in-app link inside
  it activates through the consumer's `navigate(href, event)` instead of the
  browser. Without it, nothing changes.
  - `owns(href, anchor)` decides which links the scope routes. By default it
    takes same-origin paths and leaves fragments, other origins and non-HTTP
    schemes to the browser.
  - `resolve(to)` turns a destination into the href a link renders.
- `Toaster` is the one region where queued transient notifications appear. It
  renders a `queue` from `createToastQueue()`:
  - at most 3 toasts show at once, and the rest wait in arrival order;
  - danger and warning toasts are announced as alerts, the others as status;
  - a toast with an action persists until it is dismissed;
  - timers pause while the person is reading or acting: hover, focus, or the
    window losing focus;
  - inside an open modal dialog, the region moves into the dialog so it stays
    reachable.

## Celebration

Wrap the confirmation in `Celebration` and set `active` when an action succeeds.
Change `triggerKey` to replay the effect while keeping the same child mounted.
Keep the confirmation text visible independently of the effect. Inherit motion
from the enclosing region so the result remains clear with motion disabled.

## ExpandableToolbar

Use this Base Kit group for secondary commands beside a file, row or preview. Keep a frequent command in the first slot with `visibleActions={1}`. Supply a stable ID, accessible label, glyph and callback for every action. Change the group key between related sets. Use `pressed` for a toggle, `disabled` for a temporarily unavailable action and `tooltip` for an optional shortcut hint.

Hover or focus previews the commands. Activate the trigger to pin, then activate the same trigger or press Escape to dismiss. Left, Right, Home and End move in visual order and skip disabled commands. Touch uses the trigger directly. The host owns action state. Svelte supports `bind:pinned` and React accepts `pinned` with `onPinnedChange`.

Use `mode="overlay"` to preserve the surrounding layout or `mode="push"` beside a shrinkable label. Align the trigger with a stable edge of the parent and leave space for all actions at the largest density. The default direction is automatic. For an explicit direction use left at the end of the row or right at the start. Both trigger glyphs and accessible labels can be customized.

Set `radius="square"` for straight edges or `radius="pill"` for a circular trigger that opens into one capsule. The default `radius="theme"` uses the theme radius. Only the first and last visible controls round on their outside edge. With `visibleActions`, the trigger becomes an interior button when expanded. Group dividers do not start another capsule.

See the [interactive example](../../apps/showcase/src/routes/examples/expandable-toolbar/+page.svelte), [React reference](../../apps/showcase/src/lib/guide/components/base.tsx) and [GPUI example](../../native/gpui/examples/expandable_toolbar.rs).
