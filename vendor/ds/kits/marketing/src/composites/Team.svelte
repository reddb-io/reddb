<script module lang="ts">
export * from "../core/models/team";
</script>

<script lang="ts">
import type {TeamMember} from "../core/models/team";
 import type {TeamContract} from "../core/contracts/team";
  import {
    Avatar,
    Card,
    GridList,
    Heading,
    Link,
    MediaObject,
    Stack,
    absoluteUrl,
    type GridListColumn,
    type SectionHeadingLevel,
  } from "@reddb-io/design-system/base";
  import type { HTMLAttributes } from "svelte/elements";
  import JsonLd from "../primitives/JsonLd.svelte";
  import { itemList, person } from "../structured-data";
  import ContentSection from "./ContentSection.svelte";
  import { team } from "./team.variants";

  interface Props extends Omit<Omit<HTMLAttributes<HTMLElement>, "children" | "class" | "title">, keyof TeamContract>, TeamContract {
    /** Extra classes merged over the root section's own. */
    class?: string;
  }

  const {
    title,
    description,
    level = 2,
    members,
    columns = 3,
    structuredData = false,
    class: className,
    ...rest
  }: Props = $props();
  const memberLevel = $derived(Math.min(level + 1, 6) as SectionHeadingLevel);
  const styles = $derived(team());
  const structured = $derived.by(() => {
    if (!structuredData) return undefined;
    const opts = structuredData === true ? {} : structuredData;
    return itemList(
      members.map((member) => ({
        name: member.name,
        url: member.href ? absoluteUrl(member.href, opts.origin) : undefined,
        description: member.bio ?? member.role,
        item: person({
          name: member.name,
          jobTitle: member.role,
          description: member.bio,
          url: member.href ? absoluteUrl(member.href, opts.origin) : undefined,
          image: member.avatarSrc ? absoluteUrl(member.avatarSrc, opts.origin) : undefined,
          worksFor: opts.organization,
        }),
      })),
      { name: title, origin: opts.origin },
    );
  });
</script>

<ContentSection
  {...(rest as Record<string, unknown>)}
  data-team
  {title}
  {description}
  {level}
  class={styles.root({ class: className })}
>
  <GridList data-team-list {columns} gap="lg" class={styles.list()}>
    {#each members as member (member.id)}
      {#snippet portrait()}
        <Avatar src={member.avatarSrc} name={member.name} fallback={member.avatarFallback} />
      {/snippet}

      <li data-team-member data-team-id={member.id} class={styles.member()}>
        <Card class={styles.card()}>
          <MediaObject media={portrait} align="center" gap="md" class={styles.relationship()}>
            <Stack gap="sm" class={styles.details()}>
              <Heading level={memberLevel} role="heading" data-team-member-name class={styles.name()}>
                {#if member.href}<Link href={member.href}>{member.name}</Link>{:else}{member.name}{/if}
              </Heading>
              <p data-team-member-role class={styles.role()}>{member.role}</p>
              {#if member.bio}<p data-team-member-bio class={styles.bio()}>{member.bio}</p>{/if}
            </Stack>
          </MediaObject>
        </Card>
      </li>
    {/each}
  </GridList>
  {#if structured}<JsonLd data={structured} placement="inline" />{/if}
</ContentSection>
