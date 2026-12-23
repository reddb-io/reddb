# Publish a collection through the REST API

A static page can send a lead directly to `POST /rest/v1/leads`. A signed-in salesperson can read it with `GET /rest/v1/leads`. RedDB serves both requests and applies the database's policies. This guide requires RedDB v1.48.0 or later.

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

Run these policies once on a persistent database. RedDB restores their predicates, roles and operations before serving the first request after a cold start. Dropping a policy is durable too. If you are upgrading a database created by a build that kept SQL policy definitions in memory, apply the policy migration once during the upgrade. [Row-level security](/security/rls.md#observability)

Collection routes are off by default. Enable them for this database with `rest.enabled`. Set it back to `false` to turn them off.

```sql
SET CONFIG rest.enabled = true;
```

In the administrator's shell, publish the form first so the lead can refer to it. Each command declares the complete publication for one table. RedDB uses a published single-column primary key as its item ID. Here it generates the lead's ID and accepts only the form and email from the visitor.

```bash
export REDDB_HTTP_URL="$BASE"
export REDDB_API_KEY="$ADMIN_TOKEN"
red rest publish forms --fields id,name
red rest publish leads --fields id,form_id,email,status --generate-key \
  --insert form_id,email --update status --delete \
  --to-one form:form_id:forms:id \
  --visitor-from form --open-field accepting --deduplicate-by email
```

The `form` relationship connects `leads.form_id` to `forms.id`. Its `accepting` field decides whether a form is open. Repeat emails are deduplicated within that form and tenant.

## Authorize and submit a public lead

Allow visitor inserts and inspect access for the Acme tenant. The command installs a collection-specific IAM policy on the visitor group. The description shows the accepted fields, tenant source and row conditions. A conditional result means that RedDB still checks the form and the submitted row at request time.

```bash
red rest allow-visitor leads
red rest describe leads --tenant acme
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

To close public intake, remove the visitor binding from this publication and detach its generated policy. Anonymous submissions then require a session, including repeat submissions. To reopen it, run the lead publication and authorization commands again.

```bash
red rest revoke-visitor leads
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
curl -fsS "$BASE/rest/v1/leads?form_id=eq.site" -H "Authorization: Bearer $STAFF_TOKEN"
curl -i "$BASE/rest/v1/leads?status=eq.new&include=form&limit=25" -H "Authorization: Bearer $STAFF_TOKEN"
```

```bash
curl -i -X PATCH "$BASE/rest/v1/leads/$LEAD_ID" \
  -H "Authorization: Bearer $STAFF_TOKEN" -H 'Content-Type: application/json' \
  -d '{"status":"contacted"}'

curl -i -X DELETE "$BASE/rest/v1/leads/$LEAD_ID" \
  -H "Authorization: Bearer $STAFF_TOKEN" -H 'Prefer: return=representation'
```

The PATCH returns **204**. After the DELETE above, queries no longer return the row, but its values can stay in the database files. The answer is **200** with its last published values. Omit `Prefer` for an empty **204**. On a list with more results, follow the URL in the HTTP `Link` header with the same bearer to retrieve the next page.

The source checkout also includes a disposable playground in `examples/rest-collections/` with two tenants, a many-to-many tags relationship and an event queue. See the reference for relationship configuration, quotas, cache settings and errors. [Collection REST reference](/api/http.md#published-collection-resources)

## Sessions across cold starts

With a persistent database and its user vault enabled, a bearer from `POST /auth/login` works after a restart until its original `expires_at`. To end the session, send `POST /auth/logout` with the same bearer. No write role is required.

For the browser credential flow, configure the same `REDDB_BROWSER_TOKEN_SECRET_FILE` on each worker (a signing secret of at least 32 bytes) and use HTTPS. `POST /auth/browser/login` sets an HttpOnly refresh cookie. `POST /auth/browser/refresh` rotates it once, and `POST /auth/browser/logout` revokes it. If two requests rotate the same cookie concurrently, one gets a replacement and the other gets HTTP 401. A logout racing with a rotation also revokes the replacement cookie for that login.

RedWire checks the login when opening a connection and before accepting each new data command. Once logout succeeds, the next data command on an open connection for that login receives an error and the server closes the connection. A query accepted before logout may finish. Other logins of the same user keep working. Every worker also rejects new connections for the revoked login, including after a cold start. Rotating the cookie keeps the login active. After upgrading all workers, a browser with an older access JWT can use its live refresh cookie to obtain a session-bound JWT.

Keep the local database's support directory (for example, `app.rdb.red/credentials.v1` for `app.rdb`) with the database when moving it. For serverless deployments, point all workers at the same database object key and a backend that supports conditional writes. Each worker checks the shared credential record. Logout completes after the revocation is stored, independently of data checkpoints.

Protect this namespace with the same storage permissions as the database. Restoring an older copy of the credential registry itself can undo revocations. Sessions issued by an older, memory-only server require one fresh login after upgrade.
