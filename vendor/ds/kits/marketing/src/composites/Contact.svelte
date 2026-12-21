<!-- Caller-owned contact fields composed through the canonical native Form contract. -->
<script module lang="ts">
  import type { HTMLInputAttributes } from "svelte/elements";

  export interface ContactField {
    name: string;
    label: string;
    kind?: "input" | "textarea";
    type?: HTMLInputAttributes["type"];
    value?: string;
    autocomplete?: HTMLInputAttributes["autocomplete"];
    inputmode?: HTMLInputAttributes["inputmode"];
    placeholder?: string;
    rows?: number;
    help?: string;
    error?: string;
    required?: boolean;
    disabled?: boolean;
  }
</script>

<script lang="ts">
 import type {ContactContract} from "../core/contracts/contact";
  import { Button, Field, Form, Input, Textarea } from "@reddb-io/design-system/base";
  import type { HTMLFormAttributes } from "svelte/elements";
  import { contact } from "./conversion.variants";

  interface Props extends Omit<Omit<HTMLFormAttributes, "children" | "class">, keyof ContactContract>, ContactContract {
    /**
     * Fields in display order, each a labelled `Input` or, with `kind: "textarea"`, a `Textarea`.
     */
    fields: readonly ContactField[];
    /** Extra classes, merged over the form root's own. */
    class?: string;
  }

  const uid = $props.id();
  const {
    fields,
    submitLabel,
    error,
    "data-track": dataTrack,
    "data-track-location": dataTrackLocation,
    "data-track-label": dataTrackLabel,
    class: className,
    fieldClass,
    actionsClass,
    ...rest
  }: Props = $props();
  const errorId = `${uid}-error`;
  const describedBy = $derived(
    [rest["aria-describedby"], error ? errorId : undefined].filter(Boolean).join(" ") || undefined,
  );
  const styles = contact();
</script>

<Form
  {...rest}
  aria-describedby={describedBy}
  data-contact
  class={styles.root({ class: className })}
>
  {#if error}
    <p id={errorId} role="alert" data-contact-error class={styles.error()}>{error}</p>
  {/if}

  <div data-contact-fields class={styles.fields()}>
    {#each fields as field, index (`${field.name}-${index}`)}
      <Field
        id={`${uid}-${index}`}
        label={field.label}
        help={field.help}
        error={field.error}
        required={field.required}
        class={fieldClass}
      >
        {#snippet children(control)}
          {#if field.kind === "textarea"}
            <Textarea
              {...control}
              name={field.name}
              value={field.value}
              autocomplete={field.autocomplete}
              inputmode={field.inputmode}
              placeholder={field.placeholder}
              rows={field.rows}
              disabled={field.disabled}
            />
          {:else}
            <Input
              {...control}
              name={field.name}
              type={field.type ?? "text"}
              value={field.value}
              autocomplete={field.autocomplete}
              inputmode={field.inputmode}
              placeholder={field.placeholder}
              disabled={field.disabled}
            />
          {/if}
        {/snippet}
      </Field>
    {/each}
  </div>

  <div data-contact-actions class={styles.actions({ class: actionsClass })}>
    <Button
      type="submit"
      variant="primary"
      data-track={dataTrack}
      data-track-location={dataTrackLocation}
      data-track-label={dataTrackLabel}
    >{submitLabel}</Button>
  </div>
</Form>
