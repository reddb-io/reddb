# Application Kit

## Task lifecycles

`TaskList` presents caller-owned tasks in caller order. Each `TaskListItem` needs
a stable unique `id`, `title` and `state` (`queued`, `running`, `paused`, `blocked`,
`succeeded`, `failed`, `cancelled`). Optional `stateLabel` localizes the status;
`tone` overrides its default Feedback Role. Numeric `progress` draws canonical
Progress, null draws indeterminate progress, and omission hides the track.
`worker`, `estimate`, `description` and `reason` are already formatted by the
application; a reason stays visible beside a blocker or failure.

`actions(item)` receives the current task and composes application-owned controls.
The component does not execute or schedule tasks, calculate estimates, run timers,
fetch data or announce every progress tick. Applications own those lifecycles and
may add a concise status announcement after a user action. Empty lists use
EmptyState (`emptyLabel`, `emptyDescription`) or a caller-supplied `empty` snippet.

The Showcase's Resource collection, Operations inbox and Project onboarding
examples compose these contracts into complete illustrative workflows. Selection,
filtering, message read/archive state, configuration drafts and retries remain
local to those examples, outside the distributed Kits.

SidebarRail and SidebarNavigation destinations accept `badge`, `badgeLabel`,
`badgeTone` and `status: { label, tone? }`. Counts and presence are independent
of the selected destination, share its focus target, and remain in its
accessible name. Numeric rail counts above 99 display `99+` while the full
count stays accessible. SidebarPanel accepts the same markers in its heading;
rich avatar rows compose Base Indicator and StatusIndicator in ListRow's slots.

The Kit every public Product Application receives (`kit.json` routes it to
`"*"`). It is the landing place for the Harvest: components brought in from the
applications, re-based on the DS Layers, and organized here
(`.red/contexts/component-system/CONTEXT.md`).

## What is in it

Four **Primitives**, seeded from red-ui's `ui-kit` in the first two Harvest
batches (issues #7 and #8):

| Component        | What it is                                                  |
| ---------------- | ----------------------------------------------------------- |
| `Pill`           | A round-ended token — a filter, a tag — optionally dismissible. |
| `NavItem`        | One navigation entry, which says where you are and does not only tint. |
| `NodeBadge`      | A reddb node and whether the cluster can reach it.           |
| `SplitView`      | Two panes and a divider movable by pointer or by arrow key.  |

…and **Composites** including the canonical application frame and column
arrangements, command surfaces, titling surfaces, refinement controls, social surfaces,
commerce surfaces, commerce catalogue contracts, comparison, and merchandising contracts:

| Component      | What it is                                                    |
| -------------- | ------------------------------------------------------------- |
| `ListRow`      | One row of a list, rendering the element its behavior calls for; a group header draws Base Icon's chevron. |
| `StatusBar`    | A window's edge of readings and status controls, start and end; its readings are Base NumberTickers. |
| `ContextMenu`  | Pointer and keyboard context commands over canonical menu rows. |
| `CommandPalette` | Global caller-owned command search composing canonical Popover and Combobox focus. |
| `Menubar`      | Top-level application commands with roving focus and menus.     |
| `SidebarNavigation` | A vertical destination list with exactly one announced current item. |
| `SidebarPanel` | Contextual toolbar, heading actions, controls, scrolling links or rich rows, and an optional footer. |
| `SidebarRail`  | A compact workspace rail of Tooltip-labelled controls with roving focus and a caller-owned selection. |
| `BottomNavigation` | A compact, keyboard-reachable destination bar with consumer-owned placement. |
| `StoreNavigation` | A store masthead composing the canonical Base Navbar around caller-owned regions. |
| `ApplicationShell` | Keyboard bypass, product chrome, and one focusable main landmark. |
| `MultiColumnLayout` | Two or three caller-owned responsive columns in stable document order. |
| `SidebarLayout` | A named complementary landmark beside one main landmark, on either edge. |
| `SpeedDial`    | A canonical Button revealing related actions in a Popover.      |
| `Toolbar`      | A named row or column of controls with one roving tab stop.      |
| `PageHeading`  | The page's one `h1`, with caller-owned context and actions.       |
| `CardHeading`  | A compact canonical SectionHeading for a card header.             |
| `ActionPanel`  | A named Card pairing caller content with associated actions.      |
| `ProductList`  | A named responsive collection of canonical product cards.          |
| `ProductOverview` | Product identity and media with caller-owned detail and purchase controls. |
| `ProductFeature` | A product story over canonical media, heading, and flow contracts. |
| `ProductQuickview` | Product detail inside the canonical Dialog focus lifecycle.     |
| `Filter`       | One named active filter composed from the canonical ToggleGroup.  |
| `CategoryFilter` | Named multi-select categories composed from Fieldset and Checkbox. |
| `Diff`         | Caller-computed change rows, inline or side by side in a resizable SplitView. |
| `CategoryPreview` | A visibly named category destination over canonical Card, AspectRatio, and Link. |
| `Incentive` | A named value proposition over canonical MediaObject and SectionHeading. |
| `ActivityFeed` | Ordered application activity composed from the canonical Timeline. |
| `ChatMessage` | Authored conversation composed from MediaObject and Avatar. |
| `Review` | A scored authored review composed from Card, MediaObject, Avatar, and Rating. |
| `CheckoutForm` | Caller-owned checkout groups bound through canonical Form, Fieldset, Field, and Input. |
| `ShoppingCart` | Native quantity and removal controls, optional caller-owned item media, and a politely announced total inside Form. |
| `OrderSummary` | A named Card of caller-owned amounts, total, and actions. |
| `OrderHistory` | A captioned, keyboard-scrollable native table of caller-owned order facts. |

The split is mechanical, not a judgement: a Primitive imports no other Kit
component and a Composite composes at least one, and `test/taxonomy.test.ts`
reads the imports and decides. It checks both directions — a component under
`src/primitives` that reached for another is in the wrong place, and so is one
under `src/composites` that composes nothing — so the directory is a claim and
the imports are the fact.

`SplitView` is the case worth naming on the Primitive side: it composes
nothing, and the module it does import is its own behavior, which is a `.ts`
file and not a component. Universal command menus and mastheads live in Base
as `DropdownMenu` and `Navbar`; this Kit receives both through its parent edge
without retaining same-named local sources, exports, or catalogue entries.

Loading feedback is universal rather than application-directional. The former
`LoadingState` contract now lives canonically in Base as `LoadingIndicator`,
which this Kit receives through its parent edge without shadowing the name or
behavior locally.

The generic zero-data surface follows the same boundary. `EmptyState` now
lives canonically in Base, and Application receives it through inheritance
without retaining a local source, export, or catalogue entry.

## How a component is built

shadcn-svelte's split, in two files per component:

- `<name>.variants.ts` — one `tv()` call holding every class the component can
  wear, exported so a consumer can put the look on its own element without
  forking the component.
- `<Name>.svelte` — the element and its behavior, with `{...rest}` passing the
  platform straight through. No `<style>` block: a scoped stylesheet is a
  second styling source the Themes cannot reach.

A third file appears when a component's behavior is arithmetic rather than
markup — `<name>.behavior.ts`, as `SplitView` and the command surfaces have.
Everything that can be decided without a DOM lives there and is tested without
one; the component keeps only the parts that need an element. The module is
exported too, so an application building a splitter of its own gets the same
clamping instead of writing the edges again.

## How behavior enters

Managed focus is not something a Kit should write twice, so it does not write
it at all: **Bits UI** is the Composites' behavior base — the
headless Svelte 5 layer shadcn-svelte itself builds on. It brings the roving
tab stop, the wrapping arrows, typeahead, Escape, Tab-out, the ARIA roles and
the positioning; the DS brings the appearance, through the same `tv()` call
over the same Theme utilities and Density roles a Primitive uses.

The seam between the two halves is Bits' `child` snippet, which hands back the
props for an element and lets this Kit render it:

```svelte
<Bits.Trigger>
  {#snippet child({ props })}
    <Button {...props} {variant} {size}>{label}</Button>
  {/snippet}
</Bits.Trigger>
```

That is the whole recipe, and it is worth being precise about what it buys. The
classes land on the real `role="menu"` surface and the real `role="menuitem"`
rows rather than on a wrapper around them; the trigger is the Kit's own
`Button` component rather than a copy of its classes; and where Bits' own
output is wrong for the pattern — its menu separator and its group heading both
carry the run's own `role="group"` — this Kit writes the right role after the
spread, because what an application receives is this layer and not Bits'.

daisyUI was evaluated and deliberately stays out: it is appearance
only, so it cannot answer the Composite problem, and as a second styling
vocabulary it is the split-brain the anti-hardcode lint exists to prevent. What
it contributes instead is the bar — a Composite's API has to feel as
ready-to-use as daisyUI's, with good defaults and one obvious way. The
canonical Base `DropdownMenu` and `Navbar` meet that bar once for every child
Kit; Application specializations compose them explicitly when needed, as
`StoreNavigation` does with `Navbar`.

The three directional navigation surfaces share one item contract and require
`currentId` to identify exactly one destination. `SidebarNavigation` and
`BottomNavigation` render the existing `NavItem`, so native links, disabled
state, focus rings, and `aria-current` remain one contract. `StoreNavigation`
composes the canonical Base `Navbar`; its optional announcement, brand, and
actions are snippets so promotion language and commerce behavior stay in the
consumer. Bottom placement likewise remains consumer-owned rather than fixing
the component to a page arrangement.

The three application layouts stay on the same side of that boundary. The
shell composes Base `SkipLink`, `Container`, and `Stack`; the two column
arrangements compose Base `Stack` for their internal rhythm. They decide only
the reusable frame, responsive columns, landmarks, and focus order. Navigation
trees, page headings, filters, inspector panels, and all business content stay
in the snippets a Product Application supplies. Every inset and gap remains a
Density role, and none of the layouts selects Theme, Color Scheme, or Density
for the content nested inside it.

The titling surfaces keep outline semantics separate from page arrangement.
`PageHeading` always contributes the page's single `h1`; context, supporting
copy, and canonical action controls remain caller-owned. `CardHeading` composes
Base `SectionHeading`, so its visual size stays independent from the explicit
`h2`–`h6` depth chosen by the consumer. `ActionPanel` composes Base `Card` and
`SectionHeading` into a named region with one body and one footer action
cluster. None owns a page layout, form schema, or business sentence.

The commerce catalogue surfaces follow that same boundary. `ProductList`
composes Base `GridList` and `Card` into a required named collection;
`ProductOverview` and `ProductFeature` compose the canonical heading, media,
and flow contracts while accepting all product language and imagery from the
consumer. `ProductQuickview` delegates modal labeling, focus containment,
Escape dismissal, and focus return to Base `Dialog`. None selects a Theme,
Color Scheme, or Density, and none decides the page around it.

```svelte
<PageHeading title="Deployments" description="Manage releases.">
  {#snippet actions()}<Button>New deployment</Button>{/snippet}
</PageHeading>

<ActionPanel title="Production deployment">
  <DeploymentFields />
  {#snippet actions()}<Button>Save</Button>{/snippet}
</ActionPanel>
```

The refinement surfaces likewise keep query behavior and result arrangement
local. `Filter` composes Base `ToggleGroup`, so one active option, roving arrow
focus, `aria-pressed`, and optional native submission remain the canonical
contract. `CategoryFilter` composes Base `Fieldset` and `Checkbox`, so every
active category is independently announced and keyboard reachable. Consumers
own the option labels, selected values, and what changing those values does;
neither surface selects Theme, Color Scheme, or Density.

```svelte
<Filter legend="Availability" {filters} bind:value={availability} />
<CategoryFilter legend="Categories" options={categories} bind:value={selectedCategories} />
```

`Diff` presents caller-computed comparison rows without taking ownership of
source parsing or business content. Its default inline mode keeps changes in
one reading order; `mode="side-by-side"` aligns the same rows in the canonical
keyboard-resizable `SplitView`. Removal and addition feedback uses the Theme's
danger and success roles, while visible `−` and `+` markers and announced
change labels preserve the meaning without colour. All row insets and gaps
remain live Density roles, and the component selects none of the appearance
axes around its content.

```svelte
<Diff
  label="Deployment changes"
  rows={[
    { before: "replicas = 2", after: "replicas = 3" },
    { after: "health_check = true" },
  ]}
  mode="side-by-side"
/>
```

The three social surfaces keep chronology, identity, and score semantics in
their existing canonical contracts. `ActivityFeed` delegates its ordered list,
machine-readable time, and optional links to Base `Timeline`. `ChatMessage`
composes Base `MediaObject` and `Avatar` around caller-owned message content.
`Review` adds Base `Card` and a disabled Base `Rating`, whose native selected
value, visible filled and empty symbols, and numeric output make the score
perceivable without colour. Authors, timestamps, message and review copy,
actions, destinations, and the arrangement of the surrounding page all remain
consumer-owned.

The commerce surfaces own reusable relationships, never a checkout page.
`CheckoutForm` binds caller-owned field definitions to Base `Form`, `Fieldset`,
`Field`, and `Input`, so native submission and complete error associations stay
canonical. `ShoppingCart` uses the same native submission boundary for named
quantity controls and keeps its total in one polite atomic live region.
`OrderSummary` composes `Card`, `SectionHeading`, and `DescriptionList`, while
`OrderHistory` composes `SectionHeading` and `Table` for caption, header scope,
machine-readable dates, and keyboard-reachable overflow. Product names, money
formatting, field vocabulary, actions, validation policy, persistence, and page
arrangement all remain consumer-owned.

The merchandising surfaces keep the same boundary. `CategoryPreview` composes
Base `Card`, `AspectRatio`, and `Link`, so its destination is visibly named and
keyboard reachable while imagery, category language, and surrounding collection
remain caller-owned. `Incentive` composes `MediaObject` and `SectionHeading` into
a named value proposition; its artwork, copy, actions, and page placement stay
local to the Product Application. Both inherit every appearance axis and route
their rhythm through Density roles.

```svelte
<CheckoutForm {sections} submitLabel="Place order" aria-label="Checkout" />
<ShoppingCart title="Shopping cart" {items} totalLabel="Total" {total} />
<OrderSummary title="Order summary" {lines} totalLabel="Total" {total} />
<OrderHistory title="Order history" caption="Past orders" {orders} />
<CategoryPreview name="Desks" href="/categories/desks" media={categoryMedia} />
<Incentive title="Complimentary delivery" description="Orders over $50 ship free." icon={deliveryIcon} />
```

## What a page pays for

Only what it imports. Bits hydrates where it is imported and nowhere else, and
the Kit's barrel is named exports over side-effect-free modules — which is what
`"sideEffects": false` in `package.json` tells a bundler, and without which
every Primitive in the barrel survives into every bundle that touches one.

`test/tree-shaking.test.ts` is that claim as a measurement rather than a
promise: it puts two entry files through a real production build — one
importing the inherited Base `DropdownMenu`, one importing the inherited Base
`Button` — and reads the output. The menu's bundle carries the canonical
Composite, its Button, and Bits' menu, without pulling in Application
components or unrelated Bits primitives; Button's bundle carries no behavior
base at all.

## How it stays on-Brand

The Kit names colours and radii — `bg-primary`, `rounded-lg` — and never values.
Those utilities come from the Theme Layer's `@theme` surface and resolve to
`--reddb-*` custom properties, which is what lets one component render under
any Theme without knowing Themes exist.

`pnpm --filter kit-app lint` enforces it, over Composites exactly as
over Primitives — a Composite's appearance comes from the same `tv()` call over
the same utilities, so there is nothing new to lint and nothing new to learn.
The rule itself lives in `@reddb-io/kit-lint`, shared with the Base Kit since
its first component arrived (issue #47): what is this Kit's own is
`tools/lint-cli.ts` and the files it hands over.
The vocabulary it checks against is read from the generated artifacts, not
restated: a colour must be one the **Color Schemes declare**, not merely one the
Tokens Layer ships. The
difference matters — `bg-neutral-900` resolves through a real token and is
still wrong here, because no Color Scheme reassigns it, so a component wearing
it would ignore contrast changes. The showcase's per-component routes
are where you see that hold.

## How it answers to Density

Spatial values — control heights, insets, gaps — are named the same way, as
roles of the Density axis rather than as Tailwind steps: `h-8` compiles to a
fixed length, so a Kit written in steps is frozen against a density stop exactly
as a Kit written in hex would be frozen against a Theme. What a component wears
instead is a reference to the role:

```
h-[var(--reddb-spatial-control-height-md)] px-[var(--reddb-spatial-inset-md)]
```

A stop reassigns those roles onto steps of the Brand's spacing scale,
so the same component renders denser inside a `data-density="compact"` subtree
without knowing the axis exists. The neutral stop anchors every role at the step
the Kit already shipped, so adopting the axis moved nothing on screen.

Three things stay on Tailwind's own steps, and each is a decision rather than an
omission. **Type, radius and icon scale**, because density shrinks components,
not legibility — a `Kbd` cap is sized to the sentence it sits in, and a spinner
keeps the scale of the label beside it. **A width**, such as `SplitView`'s
divider, because the Brand ships no token family for widths at all. And **a
value the axis has no role at**: the axis ships three steps each of height,
inset and gap, and a Kit value that falls between them is left where it is
rather than pushed onto the nearest, which would move what the neutral renders.

The same `lint` enforces this half too. A spatial position the axis owns —
`h-*`/`min-h-*`/`max-h-*`, any padding, any gap — must name a role, and the lint
knows which steps are owned by reading where each role anchors under the neutral
stop: `h-8` compiles to 2rem, which is what `control-height-md` renders at,
so it is a violation, while `pt-1` is the same 0.25rem as `gap-sm` in a position
the axis ships no inset for and is left alone. An arbitrary value in one of
those positions holds a `--reddb-spatial-*` role or nothing: a raw length is the
same freeze spelled out, and `[var(--reddb-spacing-6)]` is a real token that no
stop reassigns. `test/fixtures/raw-spatial.variants.ts` is a component written
all four wrong ways, kept committed so the rule is known to fail; between it and
`test/density.test.ts`, where every routed value is pinned, a step the axis owns
cannot quietly come back.

## How it answers to text size and touch

The Kit sizes itself from what the reader set and from the room it has, never
from a guess about the device. Three inputs, three answers:

- **Text size.** Every role and every breakpoint is in `rem`, so the whole page
  grows with the reader's font size: a larger text setting gets larger controls
  and reaches the phone layout sooner. Android only passes its font size to the
  page when the page asks, so every page opts in beside its viewport tag:

  ```html
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <meta name="text-scale" content="scale" />
  ```

  Without it, Chrome on Android enlarges text block by block instead, so one
  dock label renders twice the size of the next. Never set a root `font-size`
  and never combine the tag with `env(preferred-text-scale)`: either scales the
  page twice.
- **Pointer.** Under a coarse pointer the touch floor raises every target to
  44px. It moves targets, not rhythm: a labelled rail tile is already larger
  than 44px, so a tablet draws the same rail as a desktop.
- **Room.** A rail shows every label or none. At Compact a labelled rail is
  about 64px wide, its tiles square and two controls across; an icon rail is
  48px under a mouse and 52px under touch, and Tiny is narrower still under a
  mouse (about 37px). A rail shorter than its destinations shrinks their tiles
  before it scrolls, down to a control's height; once a label no longer fits,
  the whole rail switches to icons and narrows, and it tries labels again when
  it grows taller. The tooltip and the accessible name always keep the label.

## Consuming it

A Product Application receives this directory as vendorable Svelte 5 source via
`ds-sync` at a pinned DS release, inside the one package the Sync
assembles, where this Kit is the `./app` subpath:

```svelte
<script lang="ts">
  import { Button, DropdownMenu, Kbd } from "@reddb-io/design-system/base";
</script>

<Button variant="secondary" size="sm">Search <Kbd keys={["Ctrl", "K"]} /></Button>

<DropdownMenu
  triggerLabel="Account"
  contentLabel="Account actions"
  items={[
    { id: "profile", label: "Profile", onselect: openProfile },
    { id: "settings", label: "Settings", href: "/settings" },
    { heading: "Workspace", items: [{ id: "members", label: "Members", onselect: openMembers }] },
  ]}
/>
```

…and the whole masthead, with the Logo the Base Kit routed to the same
consumer in the region that exists for it:

```svelte
<script lang="ts">
  import { DropdownMenu, Logo, Navbar } from "@reddb-io/design-system/base";
</script>

<Navbar
  align="center"
  links={[
    { id: "nodes", label: "Nodes", href: "/nodes", active: true },
    { id: "queries", label: "Queries", href: "/queries" },
  ]}
>
  {#snippet brand()}<Logo href="/" />{/snippet}
  {#snippet actions()}
    <DropdownMenu triggerLabel="Account" contentLabel="Account actions" items={accountItems} />
  {/snippet}
</Navbar>
```

The application shell owns one brand mark even when several of its regions
offer a brand slot. Resolve that ownership once, at the composition level:

```svelte
<script lang="ts">
  import { shellBrandRegion } from "@reddb-io/design-system/app";

  const brandRegion = shellBrandRegion({ navbar: true, rail: true });
</script>
```

The precedence is **Navbar brand region → SidebarRail top region → sidebar
panel header**. Render the shared brand snippet only when a region matches the
resolver's result; do not pass the same mark independently to every available
slot. This keeps the composition configurable while guaranteeing one brand
mark. Omitting `navbar` selects the rail, and omitting both selects the panel
header.

The application frame and a sidebar arrangement use the same public subpath.
Each owns a main landmark, so they are alternative page frames rather than
landmarks to nest inside one another:

```svelte
<script lang="ts">
  import { ApplicationShell, SidebarLayout } from "@reddb-io/design-system/app";
</script>

<ApplicationShell>
  {#snippet header()}Product navigation{/snippet}
  {#snippet children()}Page content{/snippet}
</ApplicationShell>

<SidebarLayout sidebarLabel="Workspace navigation">
  {#snippet sidebar()}Navigation{/snippet}
  {#snippet children()}Workspace content{/snippet}
</SidebarLayout>
```

What lands is installable as it arrives: this Kit's own `package.json` does not
travel — out there the Kit is a subpath, not a package — and `ds-sync` folds
its runtime contract into the one manifest it assembles for the package, with
no workspace refs and none of the DS-internal scripts below
(`scripts/producer/README.md`). That contract has two entries:
`tailwind-variants` for the appearance and `bits-ui` for the Composites'
behavior, both published ranges a consumer's own install resolves. The Kit's
`tsconfig.json` does travel, with its `extends` chain inlined, so it reaches for
nothing outside the consumer tree.

Tailwind must be told to scan the vendored Kit, since it lives outside the
consumer's own source tree — see `apps/showcase/src/app.css` for the
`@source` line the showcase uses.

The same file shows the stylesheets an application has to link. One of them is
newly load-bearing: **a density stop artifact must be linked**, or the roles the
Kit's spatial classes name resolve to nothing, the declarations are dropped, and
every control loses its height and inset. `@reddb-io/tokens/density-comfortable.css`
is the neutral, declared at `:where(:root)`. `density-compact.css` is where a
`data-theme="application"` page starts. Link both, and the other two to let the
application switch stops. Declare `data-density` on the root to open at another.

Because the Kit ships as source, the compiler that judges it is the consumer's.
`tsconfig.consumer.json` is that compiler's settings — strict, with no DS base
config behind it — and the `check` command runs the consumer's own
`svelte-check` against it over `src`. A component can compile, mount and pass
every test here while failing the first `svelte-check` it meets in an
application; this is what closes that gap (issue #50), and
`test/consumer-check.test.ts` runs it on every `test` so it cannot reopen.

## Workspace sessions

`createWorkspaceSession(services)` is portable lifecycle and command behavior
shared by the native Svelte and React entrypoints. Each mount supplies fresh
services and disposes its own session on unmount. The `/app/workspace` entry
works in plain TypeScript hosts without loading component or framework types:

```ts
import { createWorkspaceSession } from "@reddb-io/design-system/app/workspace";

const session = createWorkspaceSession({ documents: new Map() });
const unsubscribe = session.on("new-document", openDocument);
session.dispatch("new-document");
session.onDispose(releaseResources);
// Unmount: aborts session.signal, drops command listeners and runs cleanup.
session.dispose();
```

Commands are synchronous and instance-local. `on` returns an unsubscribe;
`onDispose` returns an unregister. Disposal aborts first and runs cleanups in
reverse registration order, continuing through failures and then throwing one
AggregateError. Registering cleanup after disposal runs it immediately. Commands
after disposal are ignored. Services remain caller-owned; their cleanup must
be registered explicitly. This foundation does not yet provide a complete
workspace component or a database adapter.

Document identity and selection are also available without component types:

```ts
import { openWorkspaceDocument, closeWorkspaceDocument } from "@reddb-io/design-system/app/workspace/documents";

const first = openWorkspaceDocument({ items: [], activeId: null },
  { kind: "note", key: "draft", label: "Draft" }, () => crypto.randomUUID());
const closed = closeWorkspaceDocument(first.state, first.document.id);
```

These pure transitions preserve caller-defined metadata. The host owns reactive
subscriptions, persistence, unsaved-change decisions and document content.

## Commands

```
pnpm --filter kit-app test    # component tests, the Taxonomy and tree-shaking tests, the check's own tests
pnpm --filter kit-app check   # consumer svelte-check over the Kit's source, strict tsconfig
pnpm --filter kit-app lint    # anti-hardcode lint over the Kit's source: colour, radius, spatial
pnpm --filter kit-app build   # stage the vendorable source into dist/ for the release bundle
```

## Contextual sidebar panels

SidebarPanel owns the rhythm of a contextual toolbar, title with `actions`,
`controls` such as search and filters, a named native scrolling body and optional
`footer`. Its children may be SidebarNavigation links or grouped ListRows with
Avatar leading content, supporting text, timestamps and counts. Use SectionHeading
for labelled groups and native Buttons or DropdownMenu for panel actions.

`backHref` and `ondismiss` are opt-in. Supplying `toolbar` replaces the complete
contextual row, so custom actions never duplicate built-in Back or Close controls.
In a SidebarPanel, SidebarNavigation takes the panel's ground; on its own it draws
the sunken one. It never casts a shadow.
SidebarNavigation also accepts a toolbar for a simpler destination-only panel.
The `/kit/sidebar-panel` specimen exercises both forms and a rich grouped list.

For a filter menu, give `SidebarPanel` a bounded height and set `titleHidden`.
Use `controls` for search, one `CategoryFilter collapsible` per facet in the
scrolling body and `footer` for persistent actions. Use `defaultCollapsed`
for secondary facets. The native fieldset retains its selections while closed.
Start with empty arrays and show every result. Combine checked values within
each group with OR and combine active groups with AND. Unchecking the last
choice clears just that group. Clear filters resets search and all groups.
For tables, pass the selected arrays keyed by facet to `filterByFacets` from
`@reddb-io/design-system/data/DataTable`. Keep explicit settings such as
column visibility bound to their actual checked values.
Provide each option's `count` after applying search and every other facet.
Keep zeroes visible and checked choices reversible. On phones, place the same
search, groups and actions in the Drawer header, body and actions slots.
See [Host Explorer](../../apps/showcase/src/routes/examples/host-explorer/+page.svelte).

SidebarRail keeps its compact icon column free of native scrollbars; wheel, touch
and roving keyboard focus continue to scroll its collection. Content panels keep
their ordinary native scrollbar. This prevents a narrow horizontal scrollbar
from appearing when the vertical rail overflows.

### Rail groups and visible labels

`SidebarRail showLabels` places each destination label below its icon or
initials. An item with `separatorBefore: true` begins a new group with a
Divider, without adding a tab stop. Notification counts and presence remain
independent of selection. SidebarLayout follows the supplied rail width,
including label presentation and Density changes, without a second size prop.

### Coordinated primary navigation

`SidebarLayout` can own the application navigation frame from one primary item list:

```svelte
<SidebarLayout navigation={sections} currentId={currentSection} dockable>
  {#snippet header()}
    <Navbar links={products} {brand} {actions} />
  {/snippet}
  {#snippet sidebar({ item, close })}
    <!-- Render this section's menu; its native links dismiss the mobile drawer. -->
  {/snippet}
  <!-- Current page -->
</SidebarLayout>
```

The Navbar's global product links collapse into its menu at the top. The primary rail becomes a bottom dock on mobile, with up to five entries and automatic More overflow. `href` items navigate; items without `href` open a contextual sidebar. Opening a menu does not change `currentId`; the application updates that when the route changes. `dockable={false}` keeps the primary rail vertical. The docking configuration belongs to the layout so the header, rail, drawer and content spacing stay coordinated.

Set `menu: true` on an `href` item whose page has its own menu. The link still navigates, the menu opens with that page, and choosing the open area again folds the menu to give the content its width. Leave `menu` out on pages without one. Put the Product mark in `railTop`. Put notices and the account in `footerNavigation`: they use the same item as `navigation`, at the foot of the rail below a divider, and move into More on phones. With a Navbar, move the mark there and omit `railTop`. Set `menuHeading={false}` when the menu, such as a `FilterPanel`, draws its own title.

Keep the menu short: the links of the area first, then the filters of the table on the page. `/examples/cloud-databases` composes both. Append `?navbar=true` to compare it under a Navbar.

Put commands that belong in every menu, such as Settings, Preferences or Help, in `menuFooterItems`. They are `ToolbarItem`s, drawn as a plain toolbar pinned to the foot of the menu, below its scrolling content. Excess commands collapse into an overflow. Put a short state beside them, such as a sync badge or an update button, in the `menuFooterStatus` snippet (a `ReactNode` in React). A footer link closes the phone menu, like any destination in it. Don't put Settings in `footerNavigation` as well, or anything else that only matters inside a menu. On a page reached from the toolbar, set `currentId` to that tool's `id`: nothing in the rail or the dock is marked current there. Tool ids share one namespace with the navigation ids.

On a phone the menu opens as a sheet between the header and the dock, not over them. The dock stays visible and usable, so choosing another area switches the menu in place. The sheet shares the desktop panel's sunken surface. A scrim covers the page above the dock, and choosing the scrim, pressing Escape or using the close button closes the menu and returns focus to the control that opened it. While the menu is open, the page behind it is inert and does not scroll. The main region carries `min-h-0`, so a page that scrolls its own table keeps working inside the frame.

### The frame: title row, secondary panel and bottom panel

In navigation mode, put where the person is in `pageTitle` (a Breadcrumbs and the page's `h1`) and the page's commands in `tools`. They form the title row, which sits on the same line as the rail's first tile and the menu's title, so the table starts right below it instead of under a heading of its own. With a `header`, the title row is not drawn: the header snippet receives `{ pageTitle, tools }` and places them, so the place and its commands always sit on the highest row.

```svelte
<SidebarLayout navigation={areas} {currentId} {pageTitle} {tools}
  secondaryPanelLabel="Details" bind:secondaryPanelOpen={details}
  bottomPanelLabel="Activity" bind:bottomPanelOpen={activity}>
  {#snippet secondaryPanel({ close })}<!-- A record, a schema, documentation -->{/snippet}
  {#snippet bottomPanel({ close })}<!-- A terminal or a log -->{/snippet}
  <!-- Current page -->
</SidebarLayout>
```

`secondaryPanel` is a second surface on the edge opposite the rail. From the `lg` step it is a column beside the main region; below it, a drawer from that edge. `bottomPanel` docks at the foot of the main column from the `md` step and opens as a sheet on a phone. Both open states are bindable, report through `onsecondarypanelopenchange` and `onbottompanelopenchange` (`onSecondaryPanelOpenChange` and `onBottomPanelOpenChange` in React), and hand the snippet a `close` operation. On a phone one surface shows at a time: opening the menu, the drawer or the sheet closes the others. Put toggles for both panels in `tools`, as `/examples/cloud-databases` does.

Use the existing `rail` snippet for organization/workspace switchers. Those keep their existing presentation rather than automatically becoming page navigation. See `/examples/responsive-navigation` for the complete composition and append `?dock=false` to review the opt-out.

## Compact operational components

`TaskCard` accepts a shared `TaskListItem` and optional caller actions. TaskList
composes the same content. `TelemetryRow` separates the resource measurement from
operational status and an independent condition. `PropertyPanel` displays named
read-only properties with optional header actions.

`PhaseSummary` takes explicit named gates (`pending`, `running`, `passed`,
`failed`); neither 100% progress nor delivery count approves a result.
`PlaybackControls` reports play, seek, speed and step requests. Its `playing`,
`position`, `duration` and `speed` are caller-owned: no clock or scheduling
runs in the component. Missing callbacks disable the corresponding controls.

All visual recipes and portable contracts are shared by the native Svelte and
React adapters. The four `/examples/labs-*` references compose these capabilities
with Data visualizations; App itself imports no Data components.

### SettingsRow: field names and actions

SettingsRow places a setting name and description beside a native control or
independently named actions. `children` receives the field's native id,
requirement and help/error association. Help is rendered outside the label.
`actions` receives no naming overrides: an Install app action keeps that name
instead of inheriting the setting title. A self-labelled Switch also fits here.
Both flavors share the same association logic and Density-responsive recipe.

```svelte
<SettingsRow label="Signing secret" description="Use at least 16 characters.">
  {#snippet children(control)}<Input {...control} type="password" />{/snippet}
</SettingsRow>
<SettingsRow label="HTTPS and mobile access" description="Connect another device.">
  {#snippet actions()}<Button onclick={configureHttps}>Configure HTTPS</Button>{/snippet}
</SettingsRow>
```

```tsx
<SettingsRow label="Signing secret" description="Use at least 16 characters.">
  {control => <Input {...control} type="password" />}
</SettingsRow>
<SettingsRow label="HTTPS and mobile access" description="Connect another device."
  actions={<Button onClick={configureHttps}>Configure HTTPS</Button>} />
```

`/examples/settings-composition` exercises full native React and Svelte panels,
including saved API values, async save rejection/retry, named scroll regions and
Escape/focus restoration across nested menus and dialogs. Layout constraints
remain owned by the Product Surface. Do not loosen accessible-name assertions
to hide a naming regression.

## Linked entity inspection

`EntityInspector` composes a named detail region with previous/next navigation,
a position readout, optional context, heading and dismissal. Supply `items` in
navigation order, the caller-controlled `selected` id, and `onselectedchange`.
Unknown or removed selections show `emptyLabel` and suppress stale details.
Navigation stops at collection boundaries. Omitting `ondismiss` removes Close;
the component installs no global keyboard handlers and never steals focus.
Applications own selection restoration and return focus when embedding it in
an overlay. Localize `previousLabel`, `nextLabel`, `closeLabel` and `emptyLabel`.

Project caller-owned details through `children` and optional `actions` (Svelte
snippets or React content). Compose `TaskList` or `PropertyPanel` for details;
keep scheduling and domain logic in the application. Shared ids coordinate this
panel with Data views, as shown in `/examples/operational-planning`.

### Entity journey

`EntityJourney` shows an ordered operational trail with caller-observed `state`
(`complete`, `current`, `upcoming`, `blocked`, `failed`, `skipped`), optional
`description` and caller-formatted `elapsed`. Set `stateLabel` for localized copy.
`selected` and `onselectedchange` inspect a stage without changing its execution
state. Without a callback the trail is read-only. It wraps by its own container;
long labels stay readable and interactive stages keep native button semantics.

Use the same ids with `EntityInspector` and `SceneViewport` annotations. See
`/examples/entity-follow` for the linked APM composition in both native flavors.

## Document workspaces and recovery

`WorkspaceTabs` takes stable `items: { id, label, closable?, dirty?, busy?,
disabled? }[]`, optional controlled `selected`, and `onselectedchange`. Without
`selected` it keeps local selection. Dirty drafts and execution are independent
caller-observed flags. Inactive panels stay mounted and hidden. Arrow/Home/End
keys follow native tab semantics; Delete or the separate Close button calls
`oncloserequest(id)` without removing anything. The application confirms drafts, cancels
work, persists documents and removes accepted ids. Removing a focused tab
restores focus to the surviving active tab. If an application opens a separate
confirmation overlay, it owns the return path after accepting the removal.

`ChangeReview` takes explicit caller-formatted `before`/`after` strings and
observed `pending | applying | applied | failed` states. Batch `onapplyrequest(ids)`
and `ondiscardrequest(ids)` exclude applied entries; per-item discard names one id.
Actions are requests only: keep failed changes and safe errors in `items` after
partial results. `applying` disables actions; `blockedReason` explains an apply
restriction while retaining review/discard. It executes no operation or SQL.

`ErrorBoundary` wraps a region using each framework's native client render
boundary. A failure shows safe default copy and Retry; raw exception text and
stacks are absent. `onfailure` observes the exception for application-owned logging;
`onretry` can repair state before resetting. Changing `resetKey` remounts the
region. A native `fallback({ error, retry })` projection replaces the recovery
content. Event-handler exceptions, rejected asynchronous work, and server render
failures are outside this contract and must be handled by the application.

`ShortcutHelp` composes the canonical Dialog and Kbd into a keyboard reference.
Supply contextual `groups`, platform-specific `keys`, optional `triggerLabel`
and `open` / `onopenchange`. It registers no shortcuts or global listeners.
Escape, focus containment and return use the canonical modal lifecycle.

`/examples/operations-workbench` combines all four with Base SecretValue, an
editable draft and Data EventLog. The recorded sample preserves canceled drafts,
shows explicit partial apply results, supports recovery and masks sample values
after five seconds. Its console can collapse, filter, clear and copy safe events.
Both native flavors share the example's transition functions and visual recipe.

## Sidebar space before mount

A page that writes its navigation as static HTML and mounts the sidebar later
needs the same widths, or its content jumps. `sidebarRailFrame` and
`sidebarPanelFrame` return the attributes of the components' own outer boxes, so
the DS stylesheet sizes both alike at every Density. They take the props that
change the width and run anywhere, with no framework:

```ts
import { sidebarPanelFrame, sidebarRailFrame } from "@reddb-io/design-system/app/recipes";

const attributes = (frame: Record<string, string>) =>
  Object.entries(frame).map(([name, value]) => `${name}="${value}"`).join(" ");

`<nav ${attributes(sidebarRailFrame({ showLabels: true }))}>…</nav>
 <div ${attributes(sidebarPanelFrame({ theme: "application" }))}>…</div>`;
```

Rendering the components on the server needs neither: their HTML already has the
final width.

## SidebarRail local sizing

Omitted values inherit global Density and Theme. Explicit CSS-pixel values set
only this rail's geometry, independently of Density:

```svelte
<SidebarRail label="Workspace" {items} currentId="home"
  itemSize={32} iconSize={18} itemGap={6} railWidth={72}
  railPadding={8} labelSize={12} />
```

The same prop names work in React. `SidebarRailSizing` is exported from the App
Kit for a reusable typed object. Built-in primary navigation forwards it:

```svelte
<SidebarLayout {navigation} currentId="home"
  railSizing={{ itemSize: 32, iconSize: 18, itemGap: 6, railWidth: 72 }} />
```

A rail snippet owns its own SidebarRail props. Top/bottom content remains
caller-owned: choose Avatar, Logo and Button sizes there explicitly. Geometry
props override matching root style declarations; all other styles are preserved.
No Theme, Color Scheme or Density is selected by a component.

`itemSize`, `iconSize`, `railWidth` and `labelSize` accept finite positive
numbers; `itemGap` and `railPadding` also accept zero. Invalid values refuse
rendering. The pointer floor remains 24px for fine pointers and 44px for coarse
pointers. A requested rail width grows when required to fit the item, inset and
border; icons are constrained to fit. Labelled items retain automatic height so
text can wrap. Omit individual fields to retain their global defaults.

The SidebarRail Showcase includes adjustable sliders and a global/local switch.
Browser tests check both native implementations across every Theme, Color Scheme
and Density with fine and coarse pointers. Existing roving focus, disabled
entries, selection and SidebarLayout composition remain tested independently.

With `showLabels`, destination spacing defaults to **twice Density gap-md**.
The icon-to-label gap stays Density gap-sm, so labels have breathing room
without separating the icon from its own name. Explicit `itemGap` keeps its
exact value; it is never multiplied. `labelGap` independently overrides the
icon-to-label space in CSS pixels and accepts zero. Both values remain local
and forward through `SidebarLayout.railSizing`.

The same default gap spaces the navigation list and direct children in the
`top` and `bottom` regions: Density `gap-md` for icon-only rails and
`layout-gap-sm` when labels are visible. `itemGap` overrides all three stacks,
including zero. A bottom slot can place a collapse Tooltip beside an account
DropdownMenu without duplicating that spacing. Nested caller-owned containers
retain their own layout, and slot control/icon/avatar sizes remain caller-owned.

### Workspace renderer registry

`@reddb-io/design-system/app/workspace/renderers` provides a portable,
instance-owned registry for host-defined renderers. `resolve` tries a registered
explicit override, a compatible hint, the first matching renderer and an
optional caller-selected fallback. It returns `undefined` when none is found;
the host owns the missing-renderer policy, result model and rendering adapter.

For selective Sync, include this root as
`{"app/workspace/renderers": ["WorkspaceRendererRegistry"]}`. The selected
contract does not require a component framework or Data Kit.

### Application workspace

`ApplicationWorkspace` composes a named resource navigation region, optional
commands, and controlled document tabs. The host supplies document contents,
selection and close decisions; it owns state, persistence and service lifecycle.
Both Svelte and React can instead provide a custom content region during gradual
migration. The component does not connect to a service or import the Data Kit.

## AI conversation composites

These are specialised App composites for agent conversations. The
caller owns turns, requests and models. None of them runs a model or renders
markdown.

- `PromptComposer` is the field a person writes a prompt in.
  - Settings `selectors` sit beside it, for model, agent, effort or permission.
  - One send action becomes Stop while `status` is streaming.
  - The caller handles `onsendrequest` and `onstoprequest`.
- `ToolActivity` shows what an agent did on a turn. A caller-localised `summary`
  discloses each of the `steps`, with its status and caller-owned `detail`.
- `ApprovalPrompt` asks for a decision before an agent acts. It is a non-modal
  region, announced on arrival, that never takes focus. `decisions` lists the
  choices, and `ondecide` reports the one made.
- `UsageMeter` shows how much of a `limit` is `used`, in a `unit`. It is a
  canonical Meter, toned at caller `thresholds`, with a readable amount and
  optional `segments`.

## OutcomeScreen

`OutcomeScreen` presents a successful or failed operation (`outcome`, `title`).
It adds an illustration, guidance (`description`, `note`) and caller-owned
`actions`. By default it fills the viewport for a standalone result. Set
`fullPage={false}` to place it inside a layout.

## ConfigPicker

Use `ConfigPicker` for a named choice with searchable items and optional
`subOptions`. Supply stable IDs, a `label` and the selected `value`. Keep the
selected item and sub-option together in the owner. React reports the pair
through `onSelect`. Svelte supports `bind:value`, `bind:subValue` and `onselect`.
Escape closes the active picker and returns focus to its trigger. An outside
click leaves focus with the clicked control.

## Settings and inspection

Use SettingsOverview for the scroll area and bulk disclosure toolbar. Store closed IDs in the owner. Pass the visible IDs as sections and the full list of closed IDs as collapsed. For each SettingsSection pass open and update the closed IDs with toggleSections(closed, [id]). Use matchesSetting(query, values) for search. Keep a separate set of closed keys during searches. The section keeps its children mounted when hidden so drafts and checked rows survive disclosure. Place local commands in actions.

Svelte supports bind:collapsed, bind:open and bind:value. React uses onCollapsedChange, onOpenChange and onValueChange with the corresponding values. The settings-overview example combines these controls with Data Kit SummaryTable and a locked editor.

FilterPanel places search and footer outside the scrolling groups. Start with an empty value object. Each key maps to checked values. An empty group imposes no restriction, choices within it are alternatives and separate groups must all match. Compute counts with the other groups applied. Keep the selected ID outside the filter results. Use resizable for the floating collapse control beside SidebarRail.

InspectorPanel takes heading, actions and views above independently scrolling details. Label the section and the scroll region separately. The host-explorer example keeps the selection, synchronized chart window and view in the owner.

## Listing hierarchy

Use `PageHeading` for the title and its primary action. Pass actions to the DataTable toolbar and row commands to the row slot. Each region provides its own control size. Use the same size for peers and distinguish intent with `variant` and `tone`. The form and drawer restore standard controls. Filter text follows the local caption role independently of Density.

### Svelte

```svelte
<FilterPanel title="Databases" {groups} bind:value bind:query
  searchLabel="Search databases" placeholder="Name or ID"
  showActive clearable resultLabel={summary} />
```

### React

```tsx
<FilterPanel title="Databases" groups={groups} value={value} onValueChange={setValue}
  searchLabel="Search databases" placeholder="Name or ID"
  query={query} onQueryChange={setQuery}
  showActive clearable resultLabel={summary} />
```

The owner filters the rows and formats `summary`. Add a period control in the search slot. Supply `criteria` as an array of stable IDs and localized labels for additional tags, and remove each by ID with `onremovecriterion` or `onRemoveCriterion`. Use `onclear` or `onClear` to replace individual change callbacks with one reset of all controlled values and URL parameters. When omitted, the panel clears its query and groups through the standard change callbacks. Keep an explicit `activeCount` in sync if you supply it.

## Navigation with filters

Use `FilterPanel` with the `navigation` slot and a search field. The bar at its foot starts with the commands that hide, show and clear the filters. Add any other with `footerItems`, put quiet commands beside the title with `headerItems` and on the search line with `searchItems`. Each takes `ToolbarItem`s: an `icon` with its `label` as tooltip, `pressed` for a toggle, `href` for a link and `separatorBefore` for a group. What does not fit moves into More. Any `SidebarPanel` accepts `headerItems` and `footerItems`. Pass `trigger` only to keep the toggle beside the title. In Svelte use snippets and `bind:open`. In React use nodes with `open` and `onOpenChange`. With `placement="below"` the filters start open right under the links. With `placement="replace"`, the choice for long menus, the panel starts on the links. Set `defaultOpen` to change either. The footer stays available. Closing keeps the selection and its count. Set `activeCount` to include search or a range. Without navigation the groups remain visible.

Give consecutive `SidebarNavigation` destinations a common `group`. Use `grouped` on a standalone `CategoryFilter` for uppercase headings and a leading rule. Checked groups initially expand even with `defaultCollapsed`. An empty group leaves results unrestricted. A choice combines with its peers using OR and with other groups using AND. Pass the selected values to your query and give the filtered, sorted rows stable keys for inspection.

See the Svelte Device Explorer, the React example in Network Activity and the GPUI `network_activity` example.
