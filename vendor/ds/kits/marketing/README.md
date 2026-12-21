# Marketing Kit

## PerspectiveCarousel and FlipCard

`PerspectiveCarousel` accepts Base `CarouselSlide` content or Image descriptors.
It composes canonical Carousel navigation and pause behavior around Card surfaces;
adjacent previews are inert and excluded from accessibility. `autoplay` is opt-in
and suspended under reduced motion. Controls remain available without hover or
gesture. Empty and single-slide sets disable navigation. Reduced motion removes
perspective and previews, presenting one stationary slide.

`FlipCard` accepts `label`, `front` and `back` snippets, `bind:flipped` and
`onflippedchange`. A persistent canonical Button switches sides; native links and
controls belong to the active face. The taller face reserves the shared height,
and programmatic changes restore focus from hidden content. `disabled` keeps the
current face readable. Both components inherit every appearance axis and add no
engine or motion dependency.

The general directional child of the Base Kit. A Product Application that
declares `marketing` receives the transitive union `base` + `marketing`, and
imports each contract from its explicit subpath:

```svelte
<script lang="ts">
  import { Logo } from "@reddb-io/design-system/base";
  import { HeroCta, SiteHeader } from "@reddb-io/design-system/marketing";
</script>

<Logo layout="horizontal" />
<SiteHeader items={navigation} />
<HeroCta href="/start">Start now</HeroCta>
```

`kit.json` declares `audience: "*"`. Marketing direction is semantic ownership,
not privacy: any authorized Product Application may declare this Kit. A
confidential or product-specific addon can carry its own allowlist and remains
separately denyable by the same routing machinery.

## WebMCP for public pages

The Marketing Kit exports `getWebMcpContext`, `registerWebMcpTools`, and
`WebMcpTool` in both framework flavors. Detect support after mounting and
load tool definitions only when the document supports registration. Pass an
`AbortController` and abort it when the owning page or layout unmounts. A
registration failure aborts the group so it cannot leave a partial tool set.
This helper tracks the experimental browser API. The application owns the
tool schemas, permissions, data, and results.

## HeroCta

`HeroCta` is an explicitly named specialization of the canonical Base
`Button`. It renders that component in anchor mode at its large size and
delegates variants, native anchor attributes, loading, disabled, block, and
class merging to Base. The Marketing subpath does not export `Button`, so Kit
selection cannot shadow or replace the universal contract.

The component is deliberately smaller than a hero. Headline, supporting copy,
imagery, layout, number and arrangement of actions, campaign data, and business
content stay in the Product Application page that owns them. `HeroCta` is only
the stable directional control inside that local assembly.

The usual Extension Seam remains optional: a Product Application owns its
vendored source and may edit or diverge from it, while the Base Button's public
variants and typed API provide the lower-friction path when composition is
enough.

## Banner

`Banner` is a named announcement region composed from canonical Base `Card`,
`Stack`, and `Button` contracts. Its title labels the region, caller-owned
content and actions remain native, and `dismissible` adds a focusable Button
that removes the Banner and calls `ondismiss`. Placement, copy, destination,
and persistence policy remain local to the Product Application.

## Hero

`Hero` composes Base `Container` and `Stack` into a labeled marketing attention
region. The caller supplies the eyebrow, title, description, semantic heading
level, action snippet, and accessible media. The component owns only the
Density-aware internal flow; surrounding page composition and every piece of
business content remain with the Product Application.

## Promotion

`Promotion` composes the canonical Base `Card`, `SectionHeading`, and `Stack`
with the Marketing `HeroCta`. The caller supplies the offer copy, destination,
visible action label, semantic heading level, and accessible media. The
component owns the reusable internal relationship; campaign logic and its
placement in a page remain local.

## Marketing site chrome

`Megamenu` is a thin horizontal specialization of the canonical Base
`NavigationMenu`. Its destinations and descriptions remain caller-owned while
the Base contract owns native links, roving keyboard focus, opening, Escape
dismissal, focus restoration, and Popover appearance.

`SiteHeader` arranges three stable regions — caller-owned brand, that canonical
navigation, and caller-owned actions — inside the Base `Container`. It does not
own campaign copy, account state, or a page's placement of the header. The
mega and compact variants' drawer trigger shows `drawerLabel` (default `Menu`)
as its text, which is also its accessible name.

`Footer` provides the native footer landmark, caller-owned brand and legal
regions, and a vertically oriented Base `NavigationMenu`. Copyright, policy
language, organization structure, and page-specific columns remain local to
the Product Application.

All three use semantic color roles and live Density spacing roles. They inherit
Theme, Color Scheme, Density, and Motion from any enclosing scope; none chooses
or resets an appearance axis.

## Marketing content arrangements

`ContentSection` is the canonical named region for a caller-authored section.
It composes Base `Container`, `Stack`, and `SectionHeading`, keeps heading level
independent from visual emphasis, and accepts the consumer's eyebrow, copy, and
actions without owning a page sequence.

`FeatureSection` specializes that region with the canonical Base `MediaObject`.
The consumer supplies the visual, its accessible alternative, product detail,
and actions; `mediaSide` changes only their responsive relationship.

`BentoGrid` composes Base `GridList` and `Card` around caller-owned snippets.
Its item array is the one DOM, assistive-technology, and keyboard order. Item
sizes add column or row spans without CSS `order`, so a visually prominent card
never rewrites the story. All spacing uses live Density roles, and none of these
components selects or resets Theme, Color Scheme, Density, or Motion.

## Content discovery

`BlogSummary` specializes `ContentSection` around Base `GridList`, `Card`,
`Stack`, and `Link`. The consumer supplies article identity, order, headings,
summaries, native destinations, machine-readable and visible publication dates,
authors, and accessible media. The component owns no editorial content or page
arrangement.

`Faq` specializes `ContentSection` with the canonical Base `Accordion`. Every
caller-owned question is a canonical trigger with explicit expanded state and
an associated answer region. Single or multiple expansion and bindable state
remain the Accordion contract rather than a marketing reimplementation.

`HoverGallery` maps pointer hover onto the canonical Base `Tabs` selection while
retaining its named tablist, associated panels, roving focus, and arrow-key
navigation. Items accept either caller-owned snippet content or a declarative,
accessible image descriptor rendered through `BackgroundImage`; active panels
use a reduced-motion-safe component-owned transition. Hover never moves focus,
and the same content remains reachable without a pointing device. All three capabilities use live Density
roles and inherit Theme, Color Scheme, Density, and Motion from their enclosing
scope.

## Social proof

`Testimonial` keeps a native quotation and its `figcaption` attribution together
while composing Base `Card`, `Avatar`, `MediaObject`, and `Stack`. The quoted
words, person, role, portrait, action, and placement remain caller-owned.

`LogoCloud` composes Base `GridList` and `Link`. Every item requires an
organization name, and caller-owned artwork is decorative beside that name, so
linked and unlinked logos stay named without asking artwork to carry semantics.

`Team` specializes `ContentSection` around Base `GridList`, `Card`, `Avatar`,
`MediaObject`, `Stack`, and `Link`. The consumer supplies every person, role,
biography, destination, section heading, and array order. All three capabilities
use live Density roles and inherit Theme, Color Scheme, Density, and Motion from
their enclosing scope.

## Marketing conversion surfaces

`Pricing` turns caller-owned plans and feature values into the canonical Base
`Table`. The table owns its visible caption, column and row header scopes, and
keyboard-scrollable overflow; plan names, prices, comparisons, destinations,
and action labels remain business content supplied by the Product Application.

`NewsletterSignup` composes Base `Form`, `Field`, `Input`, and `Button` into an
inline, end-of-content, or empty-state lead-capture boundary. The canonical
Field contract keeps its label, help, required state, and current error
associated with the email control. A visually hidden, accessibility-excluded
honeypot is included in `FormData`; native posting is always prevented and the
Product Application owns copy, validation, and submit handling. Its controlled
`idle`, `submitting`, `error`, and `success` status owns disabled, retry, busy,
and confirmation presentation without taking ownership of state transitions.

`Contact` accepts caller-owned input and textarea definitions and renders each
through the same Base `Form` and `Field` contracts. It associates both field and
form-level errors without taking ownership of contact topics, routing, consent,
business rules, or page arrangement. CTA-bearing Marketing composites pass
caller-supplied `data-track`, `data-track-location`, and `data-track-label`
through untouched and never emit analytics. All three surfaces inherit every
appearance axis and use only live Density spacing roles.

## Decorative motion

`VisualAura` composes Base `Indicator` into a presentation-only glow behind
caller content. The glow is hidden from the accessibility tree, accepts a
Theme-owned semantic tone, uses a live Density role for its default spread,
and pulses only when the reader has not requested reduced motion.

`Hover3D` wraps the canonical Base `Card` with pointer-relative perspective.
The transform contributes no semantics, settles to a zero transform under
reduced motion, and never changes the card's native focus order or makes its
links and controls depend on hover.

`TextRotate` specializes the Base `Carousel` around caller-owned phrase
snippets. Carousel retains automatic selection, previous and next access, an
explicit pause control, and polite announcements only after automatic rotation
is paused. Reduced motion removes the rotate-in animation while the timer and
controls continue to make every phrase reachable. All three effects inherit
Theme, Color Scheme, Density, and Motion without selecting or resetting an
appearance axis; page arrangement and business copy remain consumer-owned.

## Declarative page blocks

These blocks take their content as typed data rather than snippets, so the
Product Application supplies every word, figure, and destination while the Kit
owns only the arrangement.

`HeroSection` is a complete hero: `eyebrow`, `headline`, `lede`, a
`trustCaption`, and exactly two actions — `affirmative` and `quiet` — rendered
as `HeroCta` in its primary and ghost variants. Each action is a
`HeroSectionCta` (`label`, `href`, optional `target`, `rel`, `onclick`, and the
three `data-track*` attributes, passed through untouched). The section is
labelled by its headline, whose level defaults to `1`. It composes Base
`Container` and `Stack`. Use `Hero` instead when the hero needs caller-owned
snippets and media.

`Tier` is one pricing tier: `eyebrow`, `name` (heading `level`, default `3`),
`price`, a `features` list, a full-width `HeroCta` from its `TierCta`, and a
`footnote`. `featured` adds a primary border and ring and a `data-featured`
hook; it carries no announced meaning, so say it in the copy when it matters.
Where `Pricing` is one comparison table across plans, `Tier` is one card per
plan for the consumer to lay out.

`FeatureGrid` renders `items` (`id`, `title`, `description`, optional `icon`
snippet and short `badge`) as Base `Card`s inside a Base `GridList`, with
`variant="cards"` or the tighter `"compact"`, a `columns` count, and a heading
`level` shared by every title (default `3`).

`StatBand` renders `stats` (`id`, `metric`, `claim`) as a description list.
`layout` is `band` or `grid`, `columns` is `2`, `3` (default), or `4`, and
`contained` (default `true`) wraps the list in the Base `Container`.

`ComparisonTable` turns `features` (`key`, `label`) and `competitors` (`id`,
`name`, and `values` keyed by feature) into the canonical Base `Table`. The
required `caption` names it, the feature column is the row header under
`detailsLabel` (default `Feature`), and a missing value renders empty.

`StackCompare` sets two lists of `{ name, detail }` side by side — `fragmented`
and `unified` — with a decorative arrow between them, stacking into one column
below the `md` breakpoint. The group is named by `label`, which defaults to
`<fragmentedTitle> compared with <unifiedTitle>`; the titles default to
`Fragmented stack` and `RedDB`.

`TechnicalList` is an ordered list of technical claims: each item has an `id`
and `title` and optionally a `meta` label, a `code` line, and a `description`.
`tone="inverted"` switches borders and secondary text to `currentColor` for use
on a dark band.

## Editorial surfaces

`BlogHero` makes a whole cover-led feature one Base `Link` with an optional
`media` snippet, `eyebrow`, and `excerpt`; the title's level defaults to `2`.

`BlogCarousel` is a named horizontal rail of article Cards with native
mandatory scroll snapping and no script. Each item is one Link with optional
`media`, `category`, and `excerpt`.

Every editorial link (`BlogHero`, each `BlogCarousel` card, each `BlogArchive`
row) is named by the text it shows, title included, and carries no
`aria-label`: WCAG 2.5.3 (Label in Name) needs the name to contain the visible
text, so speech input can activate the link by saying what it reads.

`BlogArchive` is a chronological ordered list of posts. Every date label —
`publishedLabel`, `monthLabel`, `yearLabel`, `readingLabel` — is formatted by
the caller beside a machine-readable `publishedAt`. The month and year show
only at the start of each month group; `numbered` replaces them with two-digit
ordinals.

`CategoryChip` is a counted category link whose accessible name includes the
count (`<label>, N articles`); `active` sets `aria-current="page"`.
`CategoryChipNav` lays chips out in a labelled, horizontally scrollable `nav`.
Filtering and routing stay with the page.

`EditorialArticle` is the long-form reading surface: a meta line (category,
optionally linked, a `<time>`, author, and reading label), the page's `h1` with
its description, the caller's prose as `children`, then optional `tags`, an
`engagement` snippet, and `related` posts rendered through `BlogArchive`. The
`By` prefix, the tags label, and the related section's heading are fixed
English strings in the component.

## Background media

`BackgroundImage` and `BackgroundVideo` keep a region at a `ratio` (default
16:9) or `minHeight` and layer `children` above the media in document flow.

`BackgroundImage` passes image attributes, including `alt`, to its `img`, and
adds `fit` (`cover` or `contain`), a `focal` object position, and a
Theme-aware `scrim` (`none`, `subtle`, `strong`) for text legibility.

`BackgroundVideo` passes video attributes to its `video`, which is always muted
and inline. `autoplay` (default `false`) only requests playback, and a visible
Play/Pause toggle reports its state through `aria-pressed`. When the reader
prefers reduced motion, the video is paused, the toggle is disabled, and
`autoplay` is ignored; the component follows the preference if it changes while
mounted.

## Scroll and pointer motion

`parallax` is a Svelte action that gives an element signed depth: `speed` `0`
holds it fixed, `1` scrolls normally, and negative values counter-scroll
(default `DEFAULT_PARALLAX_SPEED`, `0.5`). Pass a number or
`{ speed, debug }`. Layers sharing the nearest `[data-parallax-scene]`, or their
parent element when there is none, share one scene: where the browser supports
`animation-timeline: view()` and `ViewTimeline` and no ancestor between the
scene and its scroll source clips or scrolls, each layer runs a native
view-timeline animation;
otherwise the scene attaches one passive scroll listener to its nearest
scrolling ancestor or the window. `data-parallax-path` reports `css` or `js`.
The offset is `(1 − speed) × scrolled`, clamped to the scene's height, and
`parallaxOffset` exports that formula.

`ParallaxScene` is the bounded, clipped stage for those layers, and
`ParallaxLayer` is one depth plane applying `parallax` with its `speed`. Both
take `debug` to outline their bounds while tuning.

Under `prefers-reduced-motion: reduce`, the scene removes its scroll listener,
cancels native animations, and pins every layer at `transform: none` with
`data-parallax-disabled`. Layers also carry `motion-reduce:transform-none`,
and both components expose `data-parallax-motion="disabled"`. A change in the
preference while mounted re-syncs the scene.

`magnetic` is a Svelte action that pulls an element toward the pointer: the
pointer's offset from the element's centre times `strength` (default `0.2`),
capped at `maxDistance` pixels (default `24`), reset on `pointerleave`. Pass a
number for `strength` or `{ strength, maxDistance, debug }`; `debug` draws the
element's boundary. Under reduced motion it attaches no pointer listeners,
restores the element's original transform, and sets `data-magnetic-disabled`,
following the preference if it changes.

`ScrollDeck` is a full-viewport vertical presentation with a required `label`
and caller-owned `slides` (`label`, `content` snippet, optional `effect`). Each
slide is a focusable, mandatory scroll-snap stop announced as
`N of M — label`; PageDown and PageUp move to and focus the next or previous
slide, and a fixed progress `nav` of dots marks the current slide with
`aria-current="step"`. `onchange` reports the current index whenever paging or
scrolling changes it, and `initialIndex` sets which slide starts as current.

A slide enters with `rise` (default), `fade`, `scale`, or `none`. Where
`animation-timeline: view()` is supported, the entry is a native view-timeline
animation; otherwise an `IntersectionObserver` plays a 500 ms transition the
first time the slide becomes visible. Under reduced motion, slides render
already entered with no effect (`data-scroll-deck-motion="none"`), and paging
or dot navigation jumps instead of scrolling smoothly.

## Terminal text

`Typing` reveals `text` one character every `interval` milliseconds (default
`50`) after `delay` (default `0`), followed by an optional `▌` `cursor`
(default on). Its accessible name is always the complete text — the partial
visible text is hidden from assistive technology — and `data-typing-complete`
marks the end. Under reduced motion the complete text renders at once with no
timers.

`TerminalDemo` plays a sequence of `lines` — each `{ kind, text, pauseAfter? }`
with `kind` one of `muted`, `prompt`, `ask`, or `plain` — typing each at
`typeSpeed` milliseconds per character (default `18`) after `initialDelay`
(default `250`), then fading in an optional `answer` (`title`, `body`). `prompt`
and `ask` lines are prefixed with a fixed `red>` prompt, and `label` (default
`live`) captions the header. Assistive technology receives the complete lines
and answer as one label rather than the partial animation. Under reduced
motion every line and the answer render in full immediately, the answer
appears without a fade, and no typing cursor is shown.

## Commands

```text
pnpm --filter kit-marketing test
pnpm --filter kit-marketing check
pnpm --filter kit-marketing lint
pnpm --filter kit-marketing build
```

## SeoHead and Structured Data

`SeoHead` writes a public page's head: the title through an optional
`titleTemplate` (`%s — RedDB`), the meta description, an absolute `canonical`,
`robots`, Open Graph (type, image with width, height and alt, locale, site
name, article times), the Twitter card and `hreflang` alternates, plus optional
`jsonLd`. It is server-rendered output with no state. In development it warns
when the final title falls outside 10–60 characters, the description outside
50–160, or the canonical URL is not absolute; `SEO_LIMITS` and `validateSeo`
export the same rules for a Product Application's own build checks.

The Structured Data builders (`organization`, `website`, `article`,
`blogPosting`, `faqPage`, `product`, `offer`, `offersFromPlans`,
`softwareApplication`, `jsonLdGraph`) are pure functions; `validateStructuredData`
checks their output. `JsonLd` renders one `<script type="application/ld+json">`
with every `<`, `>` and `&` escaped. `breadcrumbList` and the serializer live
in Base, beside Breadcrumbs. Faq (from each item's `answerText`),
EditorialArticle, Pricing (from each plan's `amount`) and Base Breadcrumbs emit
their own JSON-LD only when `structuredData` opts in, so an entity the page
head already describes is never emitted twice. Titles, descriptions, canonical
URLs, images and which entities a page describes stay with the Product
Application.

## Static Marketing with native disclosure

Use `Faq interaction="native"` for an uncontrolled public FAQ that should work
before hydration and with JavaScript disabled:

```svelte
<Faq title="Questions" interaction="native" {items} structuredData />
```

The same prop works in React. Native HTML `details`/`summary` provides keyboard,
focus and expanded-state semantics. Every answer is present in SSR HTML. One
question is open at a time using a unique native group name; `multiple` permits
several. Labels, answers and structured data remain caller-owned.

The default `managed` mode keeps canonical Accordion behavior. Use it when you
need `value`, `onvaluechange` / `onValueChange`, legacy callbacks or disabled
questions. Native mode refuses those combinations explicitly. It does not run a
second JavaScript accordion engine.

A native FAQ does not remove the runtime from an otherwise hydrated page.
Server-render static reading/landing content and activate only components whose
behavior requires JavaScript. The Site Harness is an actual selective-Sync SSR
example: native landing disclosures need no browser module; articles activate
CodeBlock through `base/interaction`. See [the performance integration guide](../../docs/marketing-performance.md).
