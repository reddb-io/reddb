# @reddb-io/client-bun

## 1.67.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.67.0

## 1.66.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.66.0

## 1.65.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.65.0

## 1.64.4

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.64.4

## 1.64.3

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.64.3

## 1.64.2

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.64.2

## 1.64.1

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.64.1

## 1.64.0

### Patch Changes

- Updated dependencies [[`bad39e5`](https://github.com/reddb-io/reddb/commit/bad39e5313d02bda7c47091ec65db6cae15f1df7), [`43bcf19`](https://github.com/reddb-io/reddb/commit/43bcf19014b8141aea36d5fe9dd2e880ecbca7a9)]:
  - @reddb-io/client@1.64.0

## 1.63.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.63.0

## 1.62.37

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.37

## 1.62.36

### Patch Changes

- @reddb-io/client@1.62.36

## 1.62.35

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.35

## 1.62.34

### Patch Changes

- @reddb-io/client@1.62.34

## 1.62.33

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.33

## 1.62.32

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.32

## 1.62.31

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.31

## 1.62.30

### Patch Changes

- @reddb-io/client@1.62.30

## 1.62.29

### Patch Changes

- @reddb-io/client@1.62.29

## 1.62.28

### Patch Changes

- @reddb-io/client@1.62.28

## 1.62.27

### Patch Changes

- @reddb-io/client@1.62.27

## 1.62.26

### Patch Changes

- b9e2980: **In a cluster, writes from every client now go to all servers that own the rows.** Before, plain statements over PostgreSQL (`psql`), `insert`, `bulkInsert` and `delete` over RedWire, and rows sent with `inputStream`, changed only the rows of the server that got them, and the answer was still "ok". Create a table with `CREATE TABLE` before you write to it: the first `insert` over RedWire into a table that does not exist still creates it on one server only.

  Calls without SQL are refused in a cluster, with a message that names `query()` and `POST /query`: the HTTP and gRPC calls that create, change or delete single rows, documents, nodes, edges, vectors and keys, PostgreSQL `COPY ... FROM`, and bulk streams over RedWire.

  **A `SELECT` on one table over PostgreSQL in a cluster now gives every row or an error.** Before, it showed only the rows that the asked server held, without an error. Outside a transaction and in `BEGIN ISOLATION LEVEL READ COMMITTED` it is now complete. **A plain `BEGIN` uses `REPEATABLE READ`:** in it, and in `SERIALIZABLE`, a server can only read rows that it can show in one common state. If it holds a copy of the whole table, as in a cluster of three servers with three copies, statements without parameters work in every transaction; with parameters, use `READ COMMITTED`. If it doesn't, as with two copies, the read is refused, and the message names the two ways that work.

  A write between `BEGIN` and `COMMIT` over PostgreSQL is refused in a cluster, as it already was over HTTP. Nothing changes for a single server or for a primary with replicas.

- Updated dependencies [b9e2980]
  - @reddb-io/client@1.62.26

## 1.62.25

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.25

## 1.62.24

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.24

## 1.62.23

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.23

## 1.62.22

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.22

## 1.62.21

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.21

## 1.62.20

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.20

## 1.62.19

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.19

## 1.62.18

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.18

## 1.62.17

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.17

## 1.62.16

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.16

## 1.62.15

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.15

## 1.62.14

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.14

## 1.62.13

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.13

## 1.62.12

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.12

## 1.62.11

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.11

## 1.62.10

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.10

## 1.62.9

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.9

## 1.62.8

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.8

## 1.62.7

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.7

## 1.62.6

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.6

## 1.62.5

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.5

## 1.62.4

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.4

## 1.62.3

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.3

## 1.62.2

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.2

## 1.62.1

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.1

## 1.62.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.62.0

## 1.61.15

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.61.15

## 1.61.14

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.61.14

## 1.61.13

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.61.13

## 1.61.12

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.61.12

## 1.61.11

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.61.11

## 1.61.10

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.61.10

## 1.61.9

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.61.9

## 1.61.8

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.61.8

## 1.61.7

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.61.7

## 1.61.6

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.61.6

## 1.61.5

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.61.5

## 1.61.4

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.61.4

## 1.61.3

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.61.3

## 1.61.2

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.61.2

## 1.61.1

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.61.1

## 1.61.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.61.0

## 1.60.6

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.60.6

## 1.60.5

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.60.5

## 1.60.4

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.60.4

## 1.60.3

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.60.3

## 1.60.2

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.60.2

## 1.60.1

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.60.1

## 1.60.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.60.0

## 1.59.1

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.59.1

## 1.59.0

### Patch Changes

- Updated dependencies [[`ac5d38d`](https://github.com/reddb-io/reddb/commit/ac5d38dc2aab05d1ef0ed54eadd0dcf497b8f093)]:
  - @reddb-io/client@1.59.0

## 1.58.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.58.0

## 1.57.1

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.57.1

## 1.57.0

### Patch Changes

- Updated dependencies [[`0e83840`](https://github.com/reddb-io/reddb/commit/0e83840ea055f79da7f7e5843989e76f012e0dc6)]:
  - @reddb-io/client@1.57.0

## 1.56.1

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.56.1

## 1.56.0

### Minor Changes

- Updated dependencies []:
  - @reddb-io/client@1.56.0

## 1.55.0

### Minor Changes

- Updated dependencies []:
  - @reddb-io/client@1.55.0

## 1.54.0

### Minor Changes

- Updated dependencies []:
  - @reddb-io/client@1.54.0

## 1.53.1

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.53.1

## 1.53.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.53.0

## 1.52.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.52.0

## 1.51.5

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.51.5

## 1.51.4

### Patch Changes

- Updated dependencies [[`defaaa8`](https://github.com/reddb-io/reddb/commit/defaaa80a38692945e04409f2f0a2f04e2a0189e)]:
  - @reddb-io/client@1.51.4

## 1.51.3

### Patch Changes

- Updated dependencies [[`f066e61`](https://github.com/reddb-io/reddb/commit/f066e61079589d46477a06ac78a25f259396df48)]:
  - @reddb-io/client@1.51.3

## 1.51.2

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.51.2

## 1.51.1

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.51.1

## 1.51.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.51.0

## 1.50.2

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.50.2

## 1.50.1

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.50.1

## 1.50.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.50.0

## 1.49.4

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.49.4

## 1.49.3

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.49.3

## 1.49.2

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.49.2

## 1.49.1

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.49.1

## 1.49.0

### Patch Changes

- Updated dependencies [[`64b044e`](https://github.com/reddb-io/reddb/commit/64b044eaeafa98ba8518672a460272b6fd1af631)]:
  - @reddb-io/client@1.49.0

## 1.48.10

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.48.10

## 1.48.9

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.48.9

## 1.48.8

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.48.8

## 1.48.7

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.48.7

## 1.48.6

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.48.6

## 1.48.5

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.48.5

## 1.48.4

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.48.4

## 1.48.3

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.48.3

## 1.48.2

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.48.2

## 1.48.1

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.48.1

## 1.48.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.48.0

## 1.47.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.47.0

## 1.46.4

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.46.4

## 1.46.3

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.46.3

## 1.46.2

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.46.2

## 1.46.1

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.46.1

## 1.46.0

### Patch Changes

- Updated dependencies [[`bd491f6`](https://github.com/reddb-io/reddb/commit/bd491f673005102f59eb0be10651da8a64f9adb7)]:
  - @reddb-io/client@1.46.0

## 1.45.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.45.0

## 1.44.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.44.0

## 1.43.21

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.43.21

## 1.43.20

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.43.20

## 1.43.19

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.43.19

## 1.43.18

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.43.18

## 1.43.17

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.43.17

## 1.43.16

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.43.16

## 1.43.15

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.43.15

## 1.43.14

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.43.14

## 1.43.13

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.43.13

## 1.43.12

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.43.12

## 1.43.11

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.43.11

## 1.43.10

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.43.10

## 1.43.9

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.43.9

## 1.43.8

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.43.8

## 1.43.7

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.43.7

## 1.43.6

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.43.6

## 1.43.5

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.43.5

## 1.43.4

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.43.4

## 1.43.3

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.43.3

## 1.43.2

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.43.2

## 1.43.1

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.43.1

## 1.43.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.43.0

## 1.42.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.42.0

## 1.41.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.41.0

## 1.40.10

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.40.10

## 1.40.9

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.40.9

## 1.40.8

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.40.8

## 1.40.7

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.40.7

## 1.40.6

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.40.6

## 1.40.5

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.40.5

## 1.40.4

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.40.4

## 1.40.3

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.40.3

## 1.40.2

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.40.2

## 1.40.1

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.40.1

## 1.40.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.40.0

## 1.39.21

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.39.21

## 1.39.20

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.39.20

## 1.39.19

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.39.19

## 1.39.18

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.39.18

## 1.39.17

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.39.17

## 1.39.16

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.39.16

## 1.39.15

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.39.15

## 1.39.14

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.39.14

## 1.39.13

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.39.13

## 1.39.12

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.39.12

## 1.39.11

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.39.11

## 1.39.10

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.39.10

## 1.39.9

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.39.9

## 1.39.8

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.39.8

## 1.39.7

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.39.7

## 1.39.6

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.39.6

## 1.39.5

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.39.5

## 1.39.4

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.39.4

## 1.39.3

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.39.3

## 1.39.2

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.39.2

## 1.39.1

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.39.1

## 1.39.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.39.0

## 1.38.0

### Minor Changes

- [#2860](https://github.com/reddb-io/reddb/pull/2860) [`015220b`](https://github.com/reddb-io/reddb/commit/015220b5c8070279770da85a38fdb392cb750a65) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Add Queue Consumer v2 lifecycle controls, bounded receive backoff, optional
  concurrency, cooperative handler timeouts, and server-backed delivery lease
  heartbeats.

### Patch Changes

- Updated dependencies [[`015220b`](https://github.com/reddb-io/reddb/commit/015220b5c8070279770da85a38fdb392cb750a65)]:
  - @reddb-io/client@1.38.0

## 1.37.0

### Patch Changes

- Updated dependencies [[`d73c445`](https://github.com/reddb-io/reddb/commit/d73c4459c77a8484d932a0a0cf0d99eae1ae8017)]:
  - @reddb-io/client@1.37.0

## 1.36.11

### Patch Changes

- Updated dependencies [[`66ae92b`](https://github.com/reddb-io/reddb/commit/66ae92b949f03123a1b6b29521f45d2170f8bcf0)]:
  - @reddb-io/client@1.36.11

## 1.36.10

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.36.10

## 1.36.9

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.36.9

## 1.36.8

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.36.8

## 1.36.7

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.36.7

## 1.36.6

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.36.6

## 1.36.5

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.36.5

## 1.36.4

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.36.4

## 1.36.3

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.36.3

## 1.36.2

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.36.2

## 1.36.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.36.0

## 1.35.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.35.0

## 1.34.1

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.34.1

## 1.34.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.34.0

## 1.33.5

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.33.5

## 1.33.4

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.33.4

## 1.33.3

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.33.3

## 1.33.2

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.33.2

## 1.33.1

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.33.1

## 1.33.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.33.0

## 1.32.1

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.32.1

## 1.32.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.32.0

## 1.31.0

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.31.0

## 1.30.1

### Patch Changes

- Updated dependencies []:
  - @reddb-io/client@1.30.1

## 1.30.0

## 1.29.3

## 1.29.2

## 1.29.1

## 1.29.0

## 1.28.28

## 1.28.27

## 1.28.26

## 1.28.25

## 1.28.24

## 1.28.23

## 1.28.22

## 1.28.21

## 1.28.20

## 1.28.19

## 1.28.18

## 1.28.17

## 1.28.16

## 1.28.15

## 1.28.14

## 1.28.13

## 1.28.12

## 1.28.11

## 1.28.10

## 1.28.9

## 1.28.8

## 1.28.7

## 1.28.6

## 1.28.5

## 1.28.4

## 1.28.3

## 1.28.2

## 1.28.1

## 1.28.0

## 1.27.13

## 1.27.12

## 1.27.11

## 1.27.10

## 1.27.9

## 1.27.8

## 1.27.7

## 1.27.6

## 1.27.5

## 1.27.4

## 1.27.3

## 1.27.2

## 1.27.1

## 1.27.0

## 1.26.8

## 1.26.7

## 1.26.6

## 1.26.5

### Patch Changes

- [#2478](https://github.com/reddb-io/reddb/pull/2478) [`5d41cee`](https://github.com/reddb-io/reddb/commit/5d41cee8f0d73e40e2620ef62c075b13073fd056) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Accumulate fragmented RedWire input without repeated buffer concatenation and
  copy completed payloads directly into owned result buffers. Release consumed
  receive storage and reject pending/future queries on terminal framing, socket or
  connection-close failures, while preserving per-query engine error recovery.

## 1.26.4

## 1.26.3

## 1.26.2

## 1.26.1

## 1.26.0

## 1.25.7

## 1.25.6

## 1.25.5

## 1.25.4

## 1.25.3

## 1.25.2

## 1.25.1

## 1.25.0

## 1.24.15

## 1.24.14

## 1.24.13

## 1.24.12

## 1.24.11

## 1.24.10

## 1.24.9

## 1.24.8

## 1.24.7

## 1.24.6

## 1.24.5

## 1.24.4

## 1.24.3

## 1.24.2

## 1.24.1

## 1.24.0

## 1.23.4

## 1.23.3

## 1.23.2

## 1.23.1

## 1.23.0

## 1.22.0

## 1.21.0

## 1.20.0

## 1.18.0

## 1.17.0

### Minor Changes

- [#1517](https://github.com/reddb-io/reddb/pull/1517) [`f1f286d`](https://github.com/reddb-io/reddb/commit/f1f286ddfa034ad07826cd1bf75ab8941c21b2ac) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Harden release provenance with aggregate checksum manifests, GitHub Artifact
  Attestations, GHCR provenance/SBOM attestations, expanded release verification
  notes, and public support/release policy docs.

## 1.16.0

## 1.13.0

## 1.12.0

## 1.11.0

## 1.10.1

## 1.10.0

## 1.5.0

## 1.4.0

## 1.3.1

## 1.3.0

## 1.1.0

### Minor Changes

- [`9bef862`](https://github.com/reddb-io/reddb/commit/9bef862babe56cfbc75850c94c2b8f863a6fd8de) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Prepare the 1.1 line with parameterized query coverage across engine, transports, and drivers; ASK citation, streaming, cache, failover, audit, and gRPC/MCP surfaces; MVCC transaction recovery improvements; graph/vector/probabilistic query fixes; SDK helper APIs; and release asset hardening.

## 1.0.8

### Patch Changes

- [`c92f9e7`](https://github.com/reddb-io/reddb/commit/c92f9e7d386b459107a60a0796a25fce2c23ffc5) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Bundle of work that landed since `v1.0.7`.

  **Query / engine**

  - `SELECT … LIMIT $N OFFSET $N` parameterized — completes the `$N` bind sweep (`closes [#361](https://github.com/reddb-io/reddb/issues/361)`).
  - ASK responses now include inline `[^N]` citation markers, parsed by a dedicated `CitationParser` (`closes [#393](https://github.com/reddb-io/reddb/issues/393)`).

  **Drivers**

  - **Go.** `c.Query(ctx, sql, params...)` accepts variadic `any` bind values, routed through the binary `QueryWithParams` frame when the server advertises `FEATURE_PARAMS`. Full Go → engine type mapping documented in the driver hub page (`closes [#363](https://github.com/reddb-io/reddb/issues/363)`).
  - **JS / TS.** RedWire `QueryWithParams` frame emit + `FEATURE_PARAMS` capability negotiation in the SDK and thin client.

  **Infrastructure**

  - `lru` bumped from `0.12` → `0.16`, picking up the upstream fix for the `IterMut` Stacked Borrows UB flagged by Dependabot (alerts [#19](https://github.com/reddb-io/reddb/issues/19), [#20](https://github.com/reddb-io/reddb/issues/20)).
  - CI workflows replace `arduino/setup-protoc@v3` (Node 20-deprecated) with a local `install-protoc` composite action that downloads protoc 28.3 directly. Eliminates the deprecation warning on every job.
  - Dropped the unsupported `save-always: true` input from `Swatinem/rust-cache@v2` (silently ignored but emitted a warning per build).

## 1.0.7

### Patch Changes

- [`da708d9`](https://github.com/reddb-io/reddb/commit/da708d979ed3a2289dd5da985db48879504d6b94) Thanks [@filipeforattini](https://github.com/filipeforattini)! - Skips the stalled `v1.0.6` release. This bundles everything that landed since `v1.0.5` plus the infrastructure that makes future releases atomic.

  **Query / engine**

  - `$N` positional parameters across the query language (INSERT VALUES, SEARCH SIMILAR, SEARCH HYBRID, SEARCH TEXT, SEARCH MULTIMODAL, SEARCH SPATIAL, SEARCH INDEX — `LIMIT $N`, `MIN_SCORE $N`, `K $N`).
  - `?` positional placeholders in the parser, with mixing detection.
  - HTTP `/query` now accepts a `params` JSON array.

  **Distribution & docs**

  - Workspace crates published under the `reddb-io-*` namespace on crates.io (`reddb-io`, `reddb-io-client`, `reddb-io-server`, `reddb-io-wire`, `reddb-io-grpc-proto`, `reddb-io-client-connector`). Rust library import paths (`use reddb::…`, `use reddb_client::…`, etc.) are unchanged.
  - Per-language driver pages under `docs/clients/drivers/` (rust, python, python-asyncio, go, php, dart, cpp, zig, bun) plus a hub matrix at `docs/clients/drivers.md`.

  **Release pipeline**

  - macOS Intel binaries (`red-macos-x86_64`, `red_client-macos-x86_64`) are now produced by the release matrix.
  - Adopted [Changesets](https://github.com/changesets/changesets) for atomic version + release: the version bump and the GitHub Release tag are now produced by CI in a single step, eliminating the race that caused `@reddb-io/sdk`'s postinstall to 404 in the window between a local `pnpm version` and the release workflow finishing.
  - `postinstall` scripts now (a) print actionable recovery paths when an asset 404s and (b) skip cleanly when running from a workspace checkout (`pnpm install` in the monorepo no longer surfaces a download error).
