<script lang="ts">
  import { Alert, Button, Callout, CodeBlock, Field, Input, Stack, Text, Textarea, ToggleGroup } from '@reddb-io/design-system/base'
  import { get } from 'svelte/store'
  import { publication, publish, send, stopRest, type LocalDB } from './local-rest'

  let { open, portuguese = false, disabled = false }: {
    open: () => Promise<LocalDB>
    portuguese?: boolean
    disabled?: boolean
  } = $props()
  const t = (en: string, pt: string) => portuguese ? pt : en
  const current = get(publication)
  let table = $state(current?.table ?? 'notes')
  let fields = $state(current?.fields.join(', ') ?? 'id, body')
  let busy = $state(false)
  let method = $state('GET')
  let path = $state('/rest/v1/' + (current?.table ?? 'notes'))
  let body = $state('')
  let result = $state('')
  let error = $state('')
  const hasBody = $derived(method === 'POST' || method === 'PATCH')
  const snippet = $derived('fetch(' + JSON.stringify(path) + (method === 'GET' ? '' :
    ', ' + JSON.stringify({ method, ...(hasBody ? { headers: { 'Content-Type': 'application/json' }, body } : {}) }, null, 2)) + ')')

  function preset(next: string) {
    method = next
    path = '/rest/v1/' + table + (next === 'PATCH' || next === 'DELETE' ? '/1' : '')
    const keys = fields.split(',').map(key => key.trim())
    const value = next === 'PATCH' ? t('Updated', 'Atualizada') : t('Hello', 'Olá')
    const values = keys.map((key, index) => [key, index === 0 ? 1 : value])
    body = JSON.stringify(Object.fromEntries(next === 'PATCH' ? values.slice(1, 2) : values))
    result = error = ''
  }

  async function run() {
    if (busy || disabled) return
    busy = true
    result = error = ''
    try {
      let response: Response
      if (!$publication) {
        table = table.trim()
        const columns = fields.split(',').map(field => field.trim())
        if (![table, ...columns].every(name => /^[A-Za-z][A-Za-z_0-9]{0,99}$/.test(name))) {
          throw new Error(t('Check the table and field names.', 'Confira os nomes da tabela e dos campos.'))
        }
        response = await publish(await open(), table, columns)
        preset('GET')
      } else {
        response = await send(method, path, hasBody ? body : '')
      }
      const text = await response.text()
      result = response.status + ' ' + method + ' ' + path + (text ? '\n' + text : '')
    } catch (failure) {
      error = failure instanceof Error ? failure.message : String(failure)
    } finally { busy = false }
  }
</script>

<Stack gap="layout-sm">
  <Text role="caption">{t('Local to this tab. Writes change the open database. Reloading unpublishes the table and keeps committed rows.', 'Somente nesta aba. As alterações afetam o banco aberto. Recarregar encerra a API e mantém os dados confirmados.')}</Text>
  {#if !$publication}
    <Field id="rest-table" label={t('Table', 'Tabela')}>
      {#snippet children(control)}<Input {...control} bind:value={table} disabled={busy} />{/snippet}
    </Field>
    <Field id="rest-fields" label={t('Published fields', 'Campos publicados')} help={t('Unique key first, then editable fields.', 'Chave única primeiro, depois os campos editáveis.')}>
      {#snippet children(control)}<Input {...control} bind:value={fields} disabled={busy} />{/snippet}
    </Field>
    <Button variant="primary" disabled={busy || disabled} onclick={run}>{busy ? t('Opening…', 'Abrindo…') : t('Publish locally', 'Publicar localmente')}</Button>
  {:else}
    <Stack direction="row" gap="sm" justify="between" align="center" wrap>
      <Text>{table} · {fields}</Text>
      <Button size="sm" disabled={busy} onclick={() => { stopRest(); result = error = '' }}>{t('Unpublish', 'Despublicar')}</Button>
    </Stack>
    <ToggleGroup legend={t('Method', 'Método')} size="sm" overflow="wrap" value={method} disabled={busy}
      onvaluechange={preset} options={['GET', 'POST', 'PATCH', 'DELETE'].map(value => ({ value, label: value }))} />
    <Field id="rest-path" label={t('Request path', 'Caminho da requisição')}>
      {#snippet children(control)}<Input {...control} bind:value={path} disabled={busy} />{/snippet}
    </Field>
    {#if hasBody}
      <Field id="rest-body" label={t('JSON body', 'Corpo JSON')}>
        {#snippet children(control)}<Textarea {...control} bind:value={body} rows={2} spellcheck={false} disabled={busy} />{/snippet}
      </Field>
    {/if}
    <Button variant="primary" disabled={busy || disabled} onclick={run}>{busy ? t('Sending…', 'Enviando…') : t('Send ', 'Enviar ') + method}</Button>
    {#if result}<pre aria-live="polite" data-rest-response class="whitespace-pre-wrap break-all max-h-64 overflow-auto text-caption">{result}</pre>{/if}
    <Callout tone="info" title={t('JavaScript request', 'Requisição JavaScript')} collapsible open>
      <CodeBlock code={snippet} language="JavaScript" regionLabel="fetch()" />
    </Callout>
  {/if}
  {#if error}<Alert tone="danger">{error}</Alert>{/if}
</Stack>
