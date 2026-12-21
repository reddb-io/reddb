<script lang="ts">
  import {
    Alert,
    Button,
    Input,
    Checkbox,
    ContentState,
    EmptyState,
    LoadingIndicator,
    ToggleButton,
    StateIllustration,
    collectionView,
  } from "@reddb-io/design-system/base";
  import {
    tableEmptyCompact,
    searchEmpty,
  } from "@reddb-io/design-system/base/illustrations";
  import DataTable from "./DataTable.svelte";
  import {
    tableQueryRequest,
    filterTableRows,
    explorerTableColumns,
  } from "./table-explorer";
  import { explorerClasses as styles } from "./diff-explorer.variants";
  import { tableExplorer } from "./table-explorer.variants";
  import type { TableExplorerContract } from "./core/contracts/tableexplorer";
  interface Props extends TableExplorerContract {
    /** Called when the person retries after a failed load. */
    onretry?: () => void;
    /** Extra root classes. */
    class?: string;
  }
  let {
    label,
    columns,
    rows,
    rowKey,
    total,
    context,
    editable = false,
    changes = [],
    onchangeschange,
    queryColumns = [],
    onquery,
    onreset,
    describequery,
    identityLabel,
    state: collectionState,
    errorMessage,
    retryLabel = "Retry",
    loadingRows = 5,
    size = "md",
    onretry,
    class: className = "",
  }: Props = $props();
  const chrome = $derived.by(() => {
    const parts = tableExplorer({ size });
    return { root: parts.root(), toolbar: parts.toolbar(), filters: parts.filters(), filter: parts.filter(), grid: parts.grid(), table: parts.table(), footer: parts.footer() };
  });
  // The toolbar and footer stay; only the grid follows the state.
  const message = $derived(errorMessage ?? "Could not load rows."),
    view = $derived(collectionView(collectionState, rows.length));
  let filters = $state<Record<string, string>>({}),
    filtersOpen = $state(false),
    projectionOpen = $state(false),
    projection = $state<Record<string, boolean>>({}),
    limit = $state(200),
    busy = $state(false),
    queryError = $state<string | null>(null),
    root: HTMLElement;
  let controller: AbortController | undefined;
  $effect(() => {
    void context;
    controller?.abort();
    filters = {};
    projection = {};
    queryError = null;
    busy = false;
    return () => controller?.abort();
  });
  const visible = $derived(filterTableRows(rows, filters)),
    gridColumns = $derived(explorerTableColumns(columns, visible)),
    count = $derived(
      Object.values(filters).filter((value) => value.trim()).length,
    );
  const request = $derived(
    tableQueryRequest(
      queryColumns.filter((key) => projection[key] !== false),
      limit,
    ),
  );
  function reset() {
    controller?.abort();
    busy = false;
    onreset?.();
    clear();
    queryError = null;
  }
  function clear() {
    filters = {};
    root
      .querySelector<HTMLButtonElement>("[data-table-filter-toggle]")
      ?.focus();
  }
  async function run() {
    if (!onquery || busy) return;
    controller?.abort();
    const task = new AbortController();
    controller = task;
    busy = true;
    queryError = null;
    try {
      await onquery(request, task.signal);
      if (!task.signal.aborted) filters = {};
    } catch (cause) {
      if (!task.signal.aborted)
        queryError = cause instanceof Error ? cause.message : String(cause);
    } finally {
      if (controller === task && !task.signal.aborted) {
        busy = false;
        root
          .querySelector<HTMLButtonElement>("[data-table-run-select]")
          ?.focus();
      }
    }
  }
  function sourceKey(row: Record<string, unknown>) {
    return typeof rowKey === "function"
      ? rowKey(row, rows.indexOf(row))
      : (row[rowKey] as string | number);
  }
</script>

<section
  bind:this={root}
  data-table-explorer
  data-state={collectionState ?? "ready"}
  aria-busy={view.busy || busy ? "true" : undefined}
  aria-label={label}
  class={`${chrome.root} ${className}`}
>
    <div class={chrome.toolbar}>
      {#if onquery}<ToggleButton
          label="select"
          bind:pressed={projectionOpen}
        /><Button data-table-run-select disabled={busy} onclick={run}
          >{busy ? "Running…" : "run"}</Button
        >{#if onreset}<Button onclick={reset}>reset</Button>{/if}{/if}
      <ToggleButton
        data-table-filter-toggle
        label={`filters${count ? ` ${count}` : ""}`}
        aria-expanded={filtersOpen}
        bind:pressed={filtersOpen}
      />
      {#if count}<Button title="Clear all filters" onclick={clear}>clear</Button
        >{/if}<span>{visible.length} of {total ?? rows.length} rows</span>
      {#if collectionState === "refreshing" && !view.placeholder}<LoadingIndicator size="sm" label="Refreshing" />{/if}
    </div>
    {#if projectionOpen && onquery}<div class={styles.detail}>
        <div class={chrome.toolbar}>
          <span>Columns</span><Button onclick={() => (projection = {})}
            >all</Button
          ><Button
            onclick={() =>
              (projection = Object.fromEntries(
                queryColumns.map((key) => [key, false]),
              ))}>none</Button
          ><label
            >Limit <Input
              aria-label="Limit"
              type="number"
              min="1"
              max="1000"
              bind:value={limit}
            /></label
          >
        </div>
        <div class={chrome.toolbar}>
          {#each queryColumns as key (key)}<Checkbox
              label={key}
              checked={projection[key] !== false}
              oncheckedchange={(value) =>
                (projection = { ...projection, [key]: value })}
            />{/each}
        </div>
        {#if describequery}<pre class={styles.value}>{describequery(
              request,
            )}</pre>{/if}
      </div>{/if}
    {#if queryError}<p role="alert" class={styles.detail}>{queryError}</p>{/if}
    {#if filtersOpen}<div class={chrome.filters} data-table-filters>
        {#each columns as column (column.key)}<label class={chrome.filter}
            >{column.header}<Input
              aria-label={`Filter ${column.key}`}
              value={filters[column.key] ?? ""}
              onvaluechange={(value) =>
                (filters = { ...filters, [column.key]: String(value ?? "") })}
            /></label
          >{/each}
      </div>{/if}
    {#if view.stale}<Alert tone="danger">{message}{#if onretry} <Button size="sm" variant="secondary" onclick={onretry}>{retryLabel}</Button>{/if}</Alert>{/if}
    {#if view.placeholder}<ContentState
        state={view.placeholder}
        {label}
        errorMessage={message}
        {retryLabel}
        {onretry}
        shape="table"
        rows={loadingRows}
        columns={Math.min(12, Math.max(1, columns.length))}
        class={chrome.grid}
      >{#snippet empty()}<div
        data-renderer-empty="table"
        data-empty-reason="empty"
        class={styles.detail}
      >
        <EmptyState
          title="No rows returned"
          description="This query returned no rows. Adjust the query or run it again."
          bordered={false}
          >{#snippet media()}<StateIllustration
              art={tableEmptyCompact}
              size="md"
            />{/snippet}{#snippet actions()}{#if onquery}<Button
                disabled={busy}
                onclick={run}>Run SELECT again</Button
              >{/if}{/snippet}</EmptyState
        >
      </div>{/snippet}<span></span></ContentState
      >
    {:else}<DataTable
        caption={label}
        class={chrome.table}
        {size}
        containerClass={chrome.grid}
        captionHidden
        columns={gridColumns}
        rows={visible}
        rowKey={sourceKey}
        {editable}
        {changes}
        {onchangeschange}
        pageSize={80}
        columnVisibility={false}
      >
        {#snippet cell({
          column,
          value,
          text,
        })}{#if column.key !== gridColumns[0]?.key && value == null}<span
              class="italic text-ink-muted">NULL</span
            >{:else}<span class="block max-w-prose truncate">{text}</span
            >{/if}{/snippet}
        {#snippet empty()}<div
            data-renderer-empty="table"
            data-empty-reason="filtered"
          >
            <EmptyState
              title="No rows match these filters"
              description="Clear the column filters to show the returned rows."
              bordered={false}
              >{#snippet media()}<StateIllustration
                  art={searchEmpty}
                  size="sm"
                />{/snippet}{#snippet actions()}<Button onclick={clear}
                  >Clear filters</Button
                >{/snippet}</EmptyState
            >
          </div>{/snippet}
      </DataTable>{/if}
    <p class={chrome.footer}>
      {visible.length} of {total ?? rows.length} rows{context
        ? ` · ${context}`
        : ""}{identityLabel ? ` · ${identityLabel}` : ""}{editable
        ? " · double-click or press Enter to stage an edit"
        : ""}
    </p>
</section>
