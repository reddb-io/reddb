<script lang="ts">
  import { MediaQuery } from "svelte/reactivity";
  import { dashboardPeriodFilter, dashboardPeriodPicker } from "./dashboard-period.variants";
  import { Button, ControlGroup, Popover, Field, Icon, RangeCalendar, TimeField, Tooltip } from "@reddb-io/design-system/base";
  import { searchSelect } from "@reddb-io/design-system/base/recipes";
  import { parseDate, type DateValue } from "@internationalized/date";
  import { draftPeriodActions, minutePeriodError, periodTimes, type PeriodDates, periodBounds, periodCalendarRange, periodBoundLabel, periodShortcuts, periodPairMedia, periodTimeBounds, periodForDate, periodPresets, periodSummary, type DashboardPeriod, type DashboardPeriodFilterContract } from "./dashboard-period";

  interface Props extends DashboardPeriodFilterContract {
    /** Reports a completed calendar selection, relative shortcut or field clear. */
    onvaluechange: (value: DashboardPeriod | null) => void;
  }
  let { label, size, value, precision = "day", hourCycle = 24, presets = periodPresets, labels, placeholder = "Entire period", customLabel = "Choose dates…", referenceDate, reportClock, onvaluechange }: Props = $props();
  let preferred = $state<12 | 24>();
  const displayCycle = $derived(preferred ?? hourCycle);
  const cycles = [12, 24] as const;
  const wide = new MediaQuery(periodPairMedia);
  const paired = $derived(wide.current);
  const styles = $derived(dashboardPeriodPicker({ paired }));
  const shortcuts = $derived(periodShortcuts(presets, labels));
  let more = $state(false);
  let open = $state(false);
  let shown = $state<DateValue>();
  let range = $state<{ start: DateValue | undefined; end: DateValue | undefined }>({ start: undefined, end: undefined });
  let first = $state<DateValue>();
  let last = $state<DateValue>();
  let times = $state(periodTimes(null));
  let dates = $state<PeriodDates>();
  let error = $state<string>();
  const pending = $derived(!last && first);
  const bounds = $derived(periodBounds(first?.toString(), last?.toString()));
  const field = searchSelect();
  const frame = $derived(dashboardPeriodFilter({ size }));
  const summary = $derived(periodSummary({ label, value, labels, placeholder, hourCycle: displayCycle }));
  function show() {
    const custom = periodCalendarRange(value, reportClock);
    range = { start: custom && parseDate(custom.start), end: custom && parseDate(custom.end) };
    dates = custom;
    times = periodTimes(value, reportClock);
    error = undefined;
    first = range.start;
    last = range.end;
    shown = range.start ?? (referenceDate ? parseDate(referenceDate) : undefined);
    more = false;
    open = true;
  }
  function finishSelection(kind: "Day" | "Week") {
    if (!pending) return;
    const next = periodForDate(pending.toString(), kind);
    first = parseDate(next.start);
    last = parseDate(next.end);
    range = { start: first, end: last };
    publishDates(next);
  }
  function commit(next: DashboardPeriod) {
    onvaluechange(next);
    open = false;
  }
  function publishDates(next: PeriodDates | undefined) {
    dates = next;
    if (!next) { error = undefined; return; }
    if (precision === "day") { commit(next); return; }
    const period = { ...next, ...times };
    error = minutePeriodError(period, reportClock?.timeZone ?? "UTC");
    if (!error) onvaluechange(period);
  }
</script>
<Field {label}>
  {#snippet children(control)}
    <div class={field.row()}>
      <Popover triggerId={control.id} triggerLabel={`${summary}, ${label}`} contentLabel={customLabel} {size} triggerClass={field.trigger({ class: frame.trigger() })}
        trapFocus={false} {open} onopenchange={next => { if (next) show(); else open = false; }}
        class={styles.panel()}>
        {#snippet trigger()}
          <span class={field.summary()}>{summary}</span>
          <Icon icon="chevron-down" size="text" class={field.chevron({ withClear: !!value })} />
        {/snippet}
        {#if open}
          <div class={styles.layout()}>
          <div class={styles.main()}>
            {#if precision === "minute"}
              <div class={styles.endpoints()}>
                {#each periodTimeBounds as bound (bound.key)}
                  <div class="flex flex-col justify-end">
                    <div class={styles.tools()}>
                      <span class="text-caption text-ink-muted">{bound.caption}</span>
                      {#if bound.date === "end"}
                        <ControlGroup label="Clock format">
                          {#each cycles as clock (clock)}
                            <Button size="sm" variant="ghost" class={styles.segment()} aria-pressed={displayCycle === clock} onclick={() => preferred = clock}>{clock}h</Button>
                          {/each}
                        </ControlGroup>
                      {/if}
                    </div>
                    <div class={styles.bound()}>
                      <span>{periodBoundLabel((bound.date === "start" ? first : last)?.toString())}</span>
                      <TimeField label={bound.label} hourCycle={displayCycle} value={times[bound.key]} onvaluechange={v => { times[bound.key] = v; publishDates(dates); }} />
                    </div>
                  </div>
                {/each}
              </div>
            {:else}
              <div role="status" aria-atomic="true" class="text-heading numeric">{#if bounds}{bounds[0]} <Icon icon="arrow-right" size="text" class="inline-block align-middle rtl:-scale-x-100" aria-hidden="true" /><span class="sr-only">to</span> {bounds[1]}{:else}{customLabel}{/if}</div>
            {/if}
            {#if error}<span role="status" class="text-caption text-feedback-danger-foreground">{error}</span>{/if}
            <RangeCalendar class={paired ? styles.months() : styles.calendar()} numberOfMonths={paired ? 2 : 1} fixedWeeks={false} dayClass={styles.day()} label={customLabel} weekStartsOn={1} preventDeselect bind:placeholder={shown} bind:value={range}
              onstartvaluechange={date => first = date} onendvaluechange={date => { last = date; if (!date) dates = undefined; }}
              onvaluechange={({ start, end }) => { publishDates(start && end ? { start: start.toString(), end: end.toString() } : undefined); }} />
            {#if presets.length || pending}
              <ControlGroup label="Period shortcuts" class={styles.shortcuts({ class: "gap-x-0" })}>
                {#if pending}
                  {#each draftPeriodActions as action (action.kind)}
                    <Button size="sm" variant="ghost" class={styles.quick()} onclick={() => finishSelection(action.kind)}>{action.label}</Button>
                  {/each}
                {:else}
                  {#if shortcuts.quick.length}<span class="me-[var(--reddb-spatial-gap-sm)] text-caption text-ink-muted">Last</span>{/if}
                  {#each shortcuts.quick as shortcut (shortcut.key)}
                    <Tooltip label={`${shortcut.code} · ${shortcut.label}`} content={shortcut.label} class={styles.quick()} aria-pressed={value === shortcut.key} onclick={() => commit(shortcut.key)}>{shortcut.code}</Tooltip>
                  {/each}
                {/if}
                {#if shortcuts.extra.length}<Button size="sm" variant="ghost" class={styles.more()} aria-label="More periods" aria-expanded={more} onclick={() => more = !more}>{more ? "−" : "+"}</Button>{/if}
              </ControlGroup>
            {/if}
          </div>
          {#if more && shortcuts.extra.length}
            <div role="group" aria-label="More periods" class={styles.extras()}>
              <span class="text-label">More periods</span>
              {#each shortcuts.extra as shortcut (shortcut.key)}
                <Button size="sm" variant="ghost" class={styles.choice()} aria-pressed={value === shortcut.key} onclick={() => commit(shortcut.key)}>{shortcut.label}</Button>
              {/each}
            </div>
          {/if}
          </div>
        {/if}
      </Popover>
      {#if value}
        <Button variant="ghost" {size} class={field.clear()} aria-label={`Clear ${label}`} onclick={() => { document.getElementById(control.id)?.focus(); onvaluechange(null); }}>
          <Icon icon="x" size="text" />
        </Button>
      {/if}
    </div>
  {/snippet}
</Field>
