<!-- Email signup composed from the canonical native Form and Field contracts. -->
<script module lang="ts">
export * from "../core/models/newslettersignup";
</script>

<script lang="ts">
import type {NewsletterSignupPlacement,NewsletterSignupStatus} from "../core/models/newslettersignup";
 import type {NewsletterSignupContract} from "../core/contracts/newslettersignup";
  import { Alert, Button, Field, Form, Heading, Input, Text } from "@reddb-io/design-system/base";
  import type { HTMLFormAttributes, HTMLInputAttributes } from "svelte/elements";
  import { newsletterSignup } from "./conversion.variants";

  type HeadingLevel = 1 | 2 | 3 | 4 | 5 | 6;

  interface Props extends Omit<Omit<HTMLFormAttributes, "action" | "children" | "class" | "method" | "onsubmit" | "name">, keyof NewsletterSignupContract>, NewsletterSignupContract {
    /**
     * `autocomplete` token of the email input, so browsers can fill the address. Defaults to
     * `email`.
     */
    inputAutocomplete?: HTMLInputAttributes["autocomplete"];
    /** Submission stays in the Product Application; this component always prevents native posting. */
    onsubmit?: (event: SubmitEvent) => void;
    /** Extra classes merged over the form root's own; not applied once `status` is `success`. */
    class?: string;
  }

  const uid = $props.id();
  const {
    label,
    submitLabel,
    status = "idle",
    submittingLabel = "Submitting…",
    retryLabel = "Try again",
    successTitle = "Subscription confirmed",
    successDescription = "Your email subscription is confirmed.",
    placement = "inline",
    headline,
    description,
    level = 2,
    name = "email",
    value,
    inputAutocomplete = "email",
    placeholder,
    help,
    error,
    required = false,
    disabled = false,
    honeypotName = "website",
    onsubmit,
    "data-track": dataTrack,
    "data-track-location": dataTrackLocation,
    "data-track-label": dataTrackLabel,
    class: className,
    fieldClass,
    inputClass,
    actionsClass,
    ...rest
  }: Props = $props();
  const styles = $derived(newsletterSignup({ placement }));
  const effectiveDisabled = $derived(disabled || status === "submitting");
  const effectiveSubmitLabel = $derived(
    status === "submitting" ? submittingLabel : status === "error" ? retryLabel : submitLabel,
  );

  function delegateSubmit(event: SubmitEvent): void {
    event.preventDefault();
    onsubmit?.(event);
  }
</script>

{#if status === "success"}
  <Alert tone="success" title={successTitle} data-newsletter-success>
    {successDescription}
  </Alert>
{:else}
  <Form
    {...rest}
    data-newsletter-signup
    data-newsletter-placement={placement}
    data-newsletter-status={status}
    aria-busy={status === "submitting"}
    onsubmit={delegateSubmit}
    class={styles.root({ class: className })}
  >
  {#if headline || description}
    <div data-newsletter-intro class={styles.intro()}>
      {#if headline}
        <Heading {level} role="heading" class={styles.headline()}>{headline}</Heading>
      {/if}
      {#if description}
        <Text data-newsletter-description ink="muted" class={styles.description()}>{description}</Text>
      {/if}
    </div>
  {/if}

  <Field
    id={`${uid}-email`}
    {label}
    {help}
    {error}
    {required}
    class={styles.field({ class: fieldClass })}
  >
    {#snippet children(control)}
      <Input
        {...control}
        {name}
        {value}
        autocomplete={inputAutocomplete}
        {placeholder}
        disabled={effectiveDisabled}
        type="email"
        class={inputClass}
      />
    {/snippet}
  </Field>

  <div data-newsletter-honeypot inert aria-hidden="true" class="sr-only">
    <Input
      name={honeypotName}
      type="text"
      value=""
      autocomplete="off"
      tabindex={-1}
    />
  </div>

  <div data-newsletter-actions class={styles.actions({ class: actionsClass })}>
    <Button
      type="submit"
      variant="primary"
      disabled={effectiveDisabled}
      data-track={dataTrack}
      data-track-location={dataTrackLocation}
      data-track-label={dataTrackLabel}
    >{effectiveSubmitLabel}</Button>
  </div>
  </Form>
{/if}
