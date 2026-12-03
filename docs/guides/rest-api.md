# Publish a collection through the REST API

A static page can send a lead directly to `POST /rest/v1/leads`. A signed-in salesperson can read it with `GET /rest/v1/leads`. RedDB serves both requests and applies the database's policies. This guide uses the v1.47.0 candidate.

## Try it locally

From the source checkout, run the following command with Python 3.10+ and the candidate `red` on your PATH. The launcher opens a playground backed by a temporary database with two organizations, Acme and Orbit, and their access policies already in place.

```sh
python examples/rest-collections/demo.py --enable-rest --port 5080 --open
```

If you're building from source, run `cargo build --locked --bin red` first and add `--red target/debug/red` to the launcher command (`--red target/debug/red.exe` on Windows).

1. In the playground, keep **Acme · vendas** and click **Executar requisição**. The first GET returns lead `L42` with its form and tags. Switch to **Orbit · vendas** and run the same request. You now see Orbit's lead `L99`.
2. In a second terminal, run the command below to submit a lead as a visitor. It returns **201** with an empty body. Run it again with the same email and you get the same receipt.

   ```sh
   curl -i http://127.0.0.1:5080/rest/v1/leads -H 'Content-Type: application/json' -d '{"form_id":"site","email":"hello@example.test"}'
   ```

3. Back in the playground, select **Acme · vendas** and **Leads do formulário**, then click **Executar requisição**. You'll find one lead with `hello@example.test`. RedDB took its tenant from the form. Press Ctrl+C in the launcher's terminal when you're done.

## Set up public intake in your own database

Use a fresh database with the HTTP listener, required authentication and native IAM enabled. Run the following SQL as an administrator. The shell examples use `$BASE` for the listener URL (for example `http://127.0.0.1:5000` locally), `$ADMIN_TOKEN` for setup and `$STAFF_TOKEN` for a tenant-scoped user's native session. Keep the administrator token in the operator's shell. [First-boot setup](/deployment/first-boot.md) · [Authentication](/security/overview.md)

```sql
CREATE TABLE forms (id TEXT PRIMARY KEY, name TEXT, org TEXT NOT NULL, accepting BOOLEAN DEFAULT=false);
CREATE TABLE leads (id TEXT PRIMARY KEY, form_id TEXT NOT NULL, email EMAIL NOT NULL, status TEXT DEFAULT='new', org TEXT NOT NULL, UNIQUE (org, form_id, email));
INSERT INTO forms (id, name, org, accepting) VALUES ('site', 'Website', 'acme', true);
ALTER TABLE forms ENABLE TENANCY ON (org);
ALTER TABLE leads ENABLE TENANCY ON (org);

CREATE POLICY intake ON leads FOR INSERT TO visitor USING (org=CURRENT_TENANT());
CREATE POLICY read_leads ON leads FOR SELECT TO read USING (org=CURRENT_TENANT());
CREATE POLICY sales_read ON leads FOR SELECT TO write USING (org=CURRENT_TENANT());
CREATE POLICY edit_leads ON leads FOR UPDATE TO write USING (org=CURRENT_TENANT());
CREATE POLICY remove_leads ON leads FOR DELETE TO write USING (org=CURRENT_TENANT());
```

Publish the fields and relationships the app needs. The server generates the lead's public `id`. Item URLs use the declared application key. The internal `rid` stays private.

```sql
SET CONFIG rest.resources = '{
  "forms": {
    "key": "id", "fields": ["id", "name"],
    "relations": {"leads": {"target": "leads", "local": "id", "foreign": "form_id"}}
  },
  "leads": {
    "key": "id", "generate_key": true, "fields": ["id", "form_id", "email", "status"],
    "insert": ["form_id", "email"], "update": ["status"], "delete": true,
    "relations": {"form": {"target": "forms", "local": "form_id", "foreign": "id", "one": true}},
    "visitor_insert": {"relation": "form", "open_field": "accepting", "deduplicate_by": "email"}
  }
}';
SET CONFIG rest.enabled = true;
```

These are per-database settings in `red.config`. REST is off by default. Replacing `rest.resources` replaces the entire publication. Changes take effect on the next request. Set `rest.enabled = false` to turn off the collection routes for this database.

## Authorize and submit a public lead

As the administrator, create an IAM policy and attach it to the reserved visitor group. Publishing the route and granting the policy are separate steps. Ordinary application tables can act as forms and leads.

```bash
curl -fsS -X PUT "$BASE/admin/policies/public_capture" \
  -H "Authorization: Bearer $ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{"id":"public_capture","version":1,"statements":[{"effect":"allow","actions":["insert"],"resources":["table:leads"],"condition":{"tenant_match":true}}]}'

curl -fsS -X PUT "$BASE/admin/groups/__rest_visitor__/policies/public_capture" \
  -H "Authorization: Bearer $ADMIN_TOKEN" -H 'Content-Type: application/json' -d '{}'
```

Now send the request a browser would send. The caller supplies only the fields listed in `insert`.

```bash
curl -i "$BASE/rest/v1/leads" -H 'Content-Type: application/json' \
  -d '{"form_id":"site","email":"person@example.test"}'
```

The response is **201 with an empty body**, including on a repeat submission. The database stores one row per `(org, form_id, email)`. It looks up the open form by its globally unique public key and takes `org` from that row. A closed or unknown form returns 404. Supplying `org` in the body returns 422. Additional unique constraints on the destination must contain the generated ID or the whole deduplication key. A global unique email constraint would make intake unavailable across forms.

A static page served from the same origin can submit a lead with this function. The empty 201 is the complete receipt.

```js
async function submitLead(formId, email) {
  const response = await fetch('/rest/v1/leads', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({form_id: formId, email})
  })
  if (response.status !== 201) throw new Error(`Lead submission failed (HTTP ${response.status})`)
}
```

The visitor has no login or individual `CURRENT_USER()`. Public intake grants no read access, including through relationships and warm caches. A supplied invalid bearer receives 401. The SQL endpoint `POST /query` keeps its own authentication requirements.

To revoke public intake, detach the IAM policy. Subsequent visitor submissions to this publication receive 403 while the visitor has no applicable allow policy, including repeat submissions.

```bash
curl -fsS -X DELETE "$BASE/admin/groups/__rest_visitor__/policies/public_capture" \
  -H "Authorization: Bearer $ADMIN_TOKEN"
```

## Read and manage leads as a tenant user

For an existing `sales` user with the `write` role in tenant `acme`, attach the following IAM policy. It grants read access to both sides of the relationship and permits changes to leads. A read-only user needs the `read` role and a select policy. Use a native session from `POST /auth/login` or a native API key as the bearer. [IAM policies](/security/policies.md)

```bash
curl -fsS -X PUT "$BASE/admin/policies/manage_leads" \
  -H "Authorization: Bearer $ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{"id":"manage_leads","version":1,"statements":[{"effect":"allow","actions":["select"],"resources":["table:forms","table:leads"],"condition":{"tenant_match":true}},{"effect":"allow","actions":["update","delete"],"resources":["table:leads"],"condition":{"tenant_match":true}}]}'

curl -fsS -X PUT "$BASE/admin/users/acme.sales/policies/manage_leads" \
  -H "Authorization: Bearer $ADMIN_TOKEN" -H 'Content-Type: application/json' -d '{}'
```

List the leads for the site form, or fetch the leads and embed their form in a single request. The second request returns a JSON array with a `form` object on each matching lead. Copy the generated `id` of a lead into `LEAD_ID` for the item requests below.

```bash
curl -fsS "$BASE/rest/v1/forms/site/leads" -H "Authorization: Bearer $STAFF_TOKEN"
curl -i "$BASE/rest/v1/leads?status=eq.new&include=form&limit=25" -H "Authorization: Bearer $STAFF_TOKEN"
```

```bash
curl -i -X PATCH "$BASE/rest/v1/leads/$LEAD_ID" \
  -H "Authorization: Bearer $STAFF_TOKEN" -H 'Content-Type: application/json' \
  -d '{"status":"contacted"}'

curl -i -X DELETE "$BASE/rest/v1/leads/$LEAD_ID" \
  -H "Authorization: Bearer $STAFF_TOKEN" -H 'Prefer: return=representation'
```

The PATCH returns **204**. The DELETE above physically removes the row and returns **200** with its last published values. Omit `Prefer` for an empty **204**. On a list with more results, follow the URL in the HTTP `Link` header with the same bearer to retrieve the next page.

The source checkout also includes a disposable playground in `examples/rest-collections/` with two tenants, a many-to-many tags relationship and an event queue. See the reference for relationship configuration, quotas, cache settings and errors. [Collection REST reference](/api/http.md#published-collection-resources)
