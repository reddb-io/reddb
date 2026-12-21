<script module lang="ts">
  export type { LogEvent } from "./operational";
</script>

<script lang="ts">
  import { untrack } from "svelte";
  import { Alert, Button, ContentState, LoadingIndicator, collectionView } from "@reddb-io/design-system/base";
  import { statusIndicator } from "@reddb-io/design-system/base/recipes";
  import { listRowLeadingWidth } from "@reddb-io/design-system/app/recipes";
  import VirtualList from "./VirtualList.svelte";
  import {
    retainedEvents,
    followEvents,
    operationalToneInk,
  } from "./operational";
  import { EVENT_LOG_LAYOUT_UNITS, EVENT_LOG_ROW_UNITS, eventLog } from "./event-log.variants";
  import type { EventLogContract } from "./core/contracts/eventlog";
  import { eventLogSelectionKey, revealEventRow } from "./core/event-log-selection";
  import { ARRIVAL_MEMORY_MS, ArrivalTracker } from "./core/arrivals";
  interface Props extends EventLogContract {
    /** Called when the person retries after a failed load. */
    onretry?: () => void;
    /** Additional root classes. */
    class?: string;
  }
  let {
    label,
    events,
    limit = 200,
    query = "",
    following = false,
    onfollowingchange,
    emptyLabel = "No matching events",
    state: collectionState,
    errorMessage = "Could not load events.",
    retryLabel = "Retry",
    loadingRows = 5,
    size = "md",
    layout = "stacked",
    sourceWidth,
    framed = true,
    fill = false,
    dividers = false,
    timePosition = "trailing",
    selected = null,
    onselect,
    onretry,
    class: className,
  }: Props = $props();
  let host = $state<HTMLDivElement>();
  let suspended = $state(false);
  let unread = $state(0);
  let previous: string | undefined;

  const retained = $derived(retainedEvents(events, limit, query));
  // The header and follow control stay; only the body follows the state.
  const view = $derived(collectionView(collectionState, events.length));
  $effect(() => {
    const list = host?.querySelector<HTMLElement>("[data-virtual-list]");
    if (!list) return;
    const controller = followEvents(list, () => {
      suspended = true;
      onfollowingchange?.(false);
    });
    const enabled = following && !untrack(() => suspended);
    controller.update(enabled);
    return () => controller.destroy();
  });
  $effect(() => {
    const last = events.at(-1)?.id,
      follow = following;
    untrack(() => {
      if (follow && !suspended) unread = 0;
      else if (previous && last !== previous) {
        const at = events.findIndex((e) => e.id === previous);
        unread += at < 0 ? events.length : events.length - at - 1;
      }
      previous = last;
    });
    if (host && follow && !suspended) {
      const list = host.querySelector<HTMLElement>("[data-virtual-list]");
      if (list) list.scrollTop = list.scrollHeight;
    }
  });
  // Events that arrive after the first load rise in on the settle spring, one
  // stagger step apart; only the rows in view are drawn, so only they move.
  const tracker = new ArrivalTracker<string>();
  let arriving = $state(new Map<string, number>());
  $effect(() => {
    const keys = retained.events.map((event) => event.id);
    const marked = untrack(() => tracker.update(keys, performance.now()));
    arriving = marked;
    if (!marked.size) return;
    const timer = setTimeout(() => (arriving = tracker.current(performance.now())), ARRIVAL_MEMORY_MS);
    return () => clearTimeout(timer);
  });
  function arrival(id: string) {
    const step = arriving.get(id);
    return step === undefined ? {} : { "data-row-arriving": "", style: `--reddb-arrival-step: ${step}` };
  }
  const visual = $derived(eventLog({ size, framed, fill, dividers, bare: !framed && !onfollowingchange }));
  const lastId = $derived(retained.events.at(-1)?.id);
  const selectable = $derived(Boolean(onselect));
  // One row takes the tab stop: the selected event, else the first.
  const tabStop = $derived(retained.events.some((event) => event.id === selected) ? selected : retained.events[0]?.id);
  function rowProps(id: string) {
    return selectable
      ? { role: "button", tabindex: id === tabStop ? 0 : -1, "aria-pressed": id === selected }
      : {};
  }
  function onkeydown(event: KeyboardEvent) {
    if (!onselect || event.altKey || event.ctrlKey || event.metaKey || event.shiftKey) return;
    const ids = retained.events.map((entry) => entry.id);
    const next = eventLogSelectionKey(event.key, ids, selected);
    if (next === undefined) return;
    event.preventDefault();
    onselect(next);
    const list = host?.querySelector<HTMLElement>("[data-virtual-list]");
    if (list) revealEventRow(list, ids.indexOf(next), next);
  }
</script>

<!-- svelte-ignore a11y_no_static_element_interactions (Arrow keys from any row or the scroll region move the selection; each row is the focusable button.) -->
<div bind:this={host} data-event-log data-state={collectionState ?? "ready"} aria-busy={view.busy ? "true" : undefined} class={visual.root({ class: className })} onkeydown={selectable ? onkeydown : undefined}>
  <div class={visual.header()}>
    <p class={visual.title()}>{label}</p>
    {#if onfollowingchange}<Button
        size="sm"
        variant="ghost"
        onclick={() => {
          const next = !(following && !suspended);
          suspended = false;
          unread = 0;
          onfollowingchange?.(next);
        }}
        >{following && !suspended
          ? "Pause following"
          : `Follow latest${unread ? ` (${unread} new)` : ""}`}</Button
      >{/if}
    {#if collectionState === "refreshing" && !view.placeholder}<LoadingIndicator size="sm" label="Refreshing" />{/if}
  </div>
  {#if view.stale}<Alert tone="danger">{errorMessage}{#if onretry} <Button size="sm" variant="secondary" onclick={onretry}>{retryLabel}</Button>{/if}</Alert>{/if}
  {#if view.placeholder}
    <ContentState state={view.placeholder} {label} emptyTitle={emptyLabel} {errorMessage} {retryLabel} {onretry} shape="table" rows={loadingRows} columns={1}>
      <span></span>
    </ContentState>
  {:else}
  {#if retained.discarded}<p class={visual.text()}>
      {retained.discarded} earlier events outside retention
    </p>{/if}<VirtualList
    {label}
    items={retained.events}
    rowKey={(event) => event.id}
    rowUnits={EVENT_LOG_LAYOUT_UNITS[layout]}
    unit={EVENT_LOG_ROW_UNITS[size]}
    visibleRows={6}
    {fill}
    scrollShadow
    class={visual.scroll()}
    {emptyLabel}
    >{#snippet children(event)}{#if layout === "line"}<div data-event-id={event.id} {...rowProps(event.id)} {...arrival(event.id)} onclick={onselect ? () => onselect(event.id) : undefined} class={visual.line({ selectable, selected: event.id === selected, last: event.id === lastId })}>
        <span aria-hidden="true" class={statusIndicator({ tone: event.tone ?? "neutral" }).mark()}></span
        >{#if timePosition === "leading"}<time class={visual.figure()} datetime={event.datetime}>{event.time}</time
        >{/if}{#if event.source || sourceWidth}<span
          class={visual.tag()}
          title={event.source}
          style:width={sourceWidth ? listRowLeadingWidth(sourceWidth) : undefined}>{event.source ?? ""}</span
        >{/if}
        <p class={visual.summary()} title={event.message}>{event.message}</p
        >{#if event.duration}<span class={visual.figure()}>{event.duration}</span>{/if}
        {#if timePosition === "trailing"}<time class={visual.figure()} datetime={event.datetime}>{event.time}</time>{/if}
      </div>{:else}<div
        data-event-id={event.id}
        {...rowProps(event.id)}
        {...arrival(event.id)}
        onclick={onselect ? () => onselect(event.id) : undefined}
        class={visual.row({ selectable, selected: event.id === selected, last: event.id === lastId })}
      >
        <div class={visual.meta()}>
          <time datetime={event.datetime}>{event.time}</time
          >{#if event.source}<span title={event.source}>{event.source}</span>{/if}
        </div>
        <p
          class={visual.message()}
          title={event.message}
          style:color={operationalToneInk(event.tone)}
        >
          {event.message}
        </p>
      </div>{/if}{/snippet}</VirtualList
  >
  {/if}
</div>
