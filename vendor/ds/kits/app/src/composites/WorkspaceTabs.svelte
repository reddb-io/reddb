<script module lang="ts">
  export type { WorkspaceTab } from "../core/workspace-tabs";
</script>

<script lang="ts">
  import { type Snippet } from "svelte";
  import { Tabs as Bits } from "bits-ui";
  import { Button, quietControl } from "@reddb-io/design-system/base";
  import {
    workspaceTabs,
    workspaceSelection,
    workspaceTabsControlSize,
    mountWorkspaceFocus,
  } from "../core/workspace-tabs";
  import { workspaceTabsAppearance } from "../workspace-tabs.variants";
  import type { WorkspaceTabsContract } from "../core/contracts/workspacetabs";
  interface Props extends WorkspaceTabsContract {
    /** Native content per document; inactive panels remain mounted and hidden. */
    children?: Snippet<[{ id: string }]>;
    /** Additional composition classes. */
    class?: string;
  }
  let {
    label,
    items,
    size = "md",
    selected,
    onselectedchange,
    oncloserequest,
    oncreaterequest,
    createLabel = "New document",
    closeLabel = "Close",
    dirtyLabel = "Unsaved changes",
    busyLabel = "Running",
    panelClass,
    emptyLabel = "No open documents",
    children,
    class: className,
  }: Props = $props();
  const s = $derived(workspaceTabsAppearance({ size })),
    control = $derived(workspaceTabsControlSize(size)),
    uid = $props.id();
  let local = $state<string | null>(null);
  let root: HTMLDivElement;
  let focus: ReturnType<typeof mountWorkspaceFocus> | undefined;
  const documents = $derived(workspaceTabs(items));
  const active = $derived(
    workspaceSelection(documents, selected === undefined ? local : selected),
  );
  function select(id: string) {
    if (id === active) return;
    if (selected === undefined) local = id;
    onselectedchange?.(id);
  }
  function requestClose(id: string) {
    const item = documents.find((item) => item.id === id);
    if (item && !item.disabled && item.closable !== false) oncloserequest?.(id);
  }
  $effect(() => {
    focus = mountWorkspaceFocus(root);
    return () => focus?.destroy();
  });
  $effect(() => {
    focus?.sync(documents, active);
  });
</script>

<div bind:this={root} data-workspace-tabs class={s.root({ class: className })}>
  <Bits.Root
    class="min-h-0 flex flex-1 flex-col"
    value={active}
    onValueChange={select}
    activationMode={documents.some(item => item.href) ? "manual" : "automatic"}
    loop
  >
    <div class={s.header()}>
    <div
      data-workspace-scroll
      class={s.frame()}
      style:grid-template-columns={`repeat(${Math.max(documents.length, 1)},max-content max-content)`}
    >
      <Bits.List
        aria-label={label}
        class={s.list()}
        onkeydown={(event) => {
          if (
            event.key !== "Delete" ||
            !(event.target instanceof HTMLElement) ||
            event.target.getAttribute("role") !== "tab"
          )
            return;
          const id = event.target.dataset.workspaceTab;
          if (id && oncloserequest) {
            event.preventDefault();
            requestClose(id);
          }
        }}
      >
        {#each documents as item, index (item.id)}
          <Bits.Trigger
            value={item.id}
            style={`grid-column:${index * 2 + 1}`}
            disabled={item.disabled}
            data-workspace-item={item.id}
            data-workspace-tab={item.id}
            aria-label={`${item.label}${item.busy ? `, ${busyLabel}` : ""}`}
            aria-describedby={item.dirty || item.busy
              ? `${uid}-${encodeURIComponent(item.id)}-status`
              : undefined}
            class={quietControl({
              ink: "foreground",
              class: s.trigger({
                withClose: !!oncloserequest && item.closable !== false,
              }),
            })}
          >
            {#snippet child({ props })}
              {#snippet identity()}
            <span class="min-w-0 truncate" title={item.label}>{item.label}</span>
            {#if item.dirty || item.busy}<span
                class={s.status()}
                aria-hidden="true"
                >{item.dirty ? "•" : ""}{item.busy ? ` ${busyLabel}` : ""}</span
              ><span
                id={`${uid}-${encodeURIComponent(item.id)}-status`}
                class="sr-only"
                >{[item.dirty ? dirtyLabel : "", item.busy ? busyLabel : ""]
                  .filter(Boolean)
                  .join(", ")}</span
              >{/if}
              {/snippet}
              {#if item.href}
                <a {...props} class={quietControl({ ink: "foreground", class: props.class as string })} href={item.disabled ? undefined : item.href}
                  aria-disabled={item.disabled || undefined}
                  onclick={event => {
                    if (item.disabled) { event.preventDefault(); return; }
                    if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
                    (props.onclick as ((event: MouseEvent) => void) | undefined)?.(event);
                  }}
                  onkeydown={event => {
                    if (event.key === " " && !item.disabled) { event.preventDefault(); event.currentTarget.click(); return; }
                    // Enter belongs to the native link, including modified activation.
                    if (event.key !== "Enter") (props.onkeydown as ((event: KeyboardEvent) => void) | undefined)?.(event);
                  }}>
                  {@render identity()}
                </a>
              {:else}<button {...props} class={quietControl({ ink: "foreground", class: props.class as string })}>{@render identity()}</button>{/if}
            {/snippet}
          </Bits.Trigger>
        {/each}
      </Bits.List>
      {#each documents as item, index (item.id)}
        {#if oncloserequest && item.closable !== false}<div
            data-workspace-item={item.id}
            data-selected={active === item.id ? "" : undefined}
            class={s.close()}
            style:grid-column={index * 2 + 2}
          >
            <Button
              size={control}
              variant="ghost"
              disabled={item.disabled}
              tabindex={active === item.id ? 0 : -1}
              class={s.closeButton()}
              aria-label={`${closeLabel} ${item.label}`}
              onclick={() => requestClose(item.id)}
              ><span aria-hidden="true">×</span></Button
            >
          </div>{/if}
      {/each}
    </div>
    {#if oncreaterequest}<Button variant="ghost" size={control} class={s.create()} aria-label={createLabel} title={createLabel} onclick={oncreaterequest}><span aria-hidden="true">+</span></Button>{/if}
    </div>
    {#each documents as item (item.id)}<Bits.Content
        value={item.id}
        hidden={active !== item.id}
        data-workspace-panel={item.id}
        class={s.panel({ class: panelClass })}
        tabindex={0}>{@render children?.({ id: item.id })}</Bits.Content
      >{/each}
  </Bits.Root>
  {#if !documents.length && emptyLabel}<p class={s.empty()}>{emptyLabel}</p>{/if}
</div>
