# Secret & Password Types

RedDB has two security-native column types for storing sensitive values so
they never sit in plaintext at rest. Both are typed literal constructors on
`INSERT`: the parser recognises `SECRET('…')` and `PASSWORD('…')` and hands
the plaintext to the executor, which applies the crypto transform before the
value is written.

| Type       | At rest                                   | Insert with        | Read back                          |
| ---------- | ----------------------------------------- | ------------------ | ---------------------------------- |
| `Secret`   | AES-256-GCM ciphertext                    | `SECRET('value')`  | masked in ordinary results |
| `Password` | argon2id hash                             | `PASSWORD('plain')`| never — verify instead             |

> [!WARNING]
> Use only the fictional inputs below. Real credentials can end up in command history or logs.

## Secret

Run each statement separately on a test server. A flight status integration needs its provider token again when it refreshes the board. The server encrypts the value with AES-256-GCM using the vault key. A normal query should show the provider name and a masked token, <mark>***</mark>.

```sql
CREATE TABLE demo_providers (name TEXT, token SECRET);
INSERT INTO demo_providers (name, token)
VALUES ('departures', SECRET('demo-token'));
SELECT name, token FROM demo_providers;
```

> [!IMPORTANT]
> The server needs an initialized vault key for this insert. A server without that key rejects the write. Display masking by itself provides no encryption.

## Password

Try this in a scratch database in the browser or on a test server. A kiosk operator signs in with a passphrase. RedDB hashes it with Argon2id before storage. Verify a candidate with `VERIFY_PASSWORD`. The first attempt returns <mark>true</mark> and the second returns <mark>false</mark>. Selecting the password column displays a mask.

```sql
CREATE TABLE demo_operators (name TEXT, pw PASSWORD);
INSERT INTO demo_operators (name, pw)
VALUES ('desk', PASSWORD('example-only'));
```

### VERIFY_PASSWORD

Run both checks against the same row. A candidate is the second argument, and the first argument must be the password column.

```sql
SELECT VERIFY_PASSWORD(pw, 'example-only') AS matches
FROM demo_operators WHERE name = 'desk';
SELECT VERIFY_PASSWORD(pw, 'other-example') AS matches
FROM demo_operators WHERE name = 'desk';
```

## Worked Example

Give the operator a provider assignment. Check the login and return only the provider name for a matching operator.

```sql
CREATE TABLE demo_assignments (
  operator_name TEXT, provider TEXT, pw PASSWORD
);
INSERT INTO demo_assignments (operator_name, provider, pw)
VALUES ('desk', 'departures', PASSWORD('example-only'));
SELECT provider FROM demo_assignments
WHERE operator_name = 'desk'
  AND VERIFY_PASSWORD(pw, 'example-only') = true;
```

Change the candidate to `other-example` and the query returns no rows.

## See Also

- [Type System Overview](/types/overview.md)
- [Primitive Types](/types/primitives.md)
- [Validation & Coercion](/types/validation.md)
