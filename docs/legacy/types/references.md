# Reference Types

Reference types create cross-entity links between different data models. They enable unified queries across tables, graphs, vectors, and documents.

## NodeRef

Reference to a graph node by entity ID.

Many flights can share one **airport node**. Look it up for the current airport name.

```rust
Value::NodeRef(42)  // References node with entity_id=42
```

## EdgeRef

Reference to a graph edge by entity ID.

Point a **fare quote** at the leg it prices. Endpoints alone can be ambiguous when several flights connect the same two airports.

```rust
Value::EdgeRef(101)  // References edge with entity_id=101
```

## VectorRef

Reference to a vector embedding by entity ID.

Keep a **guide embedding** in its vector collection while editorial records point to it. This avoids copying the embedding into each translation.

```rust
Value::VectorRef(200)  // References vector with entity_id=200
```

## RowRef

Reference to a table row (table_id, row_id). Stored as 16 bytes.

An **assignment** can refer to one table row. The table identity distinguishes rows with the same ID in different tables.

```rust
Value::RowRef("users", 1)  // References row 1 in the users table
```

## KeyRef

Reference to a KV pair (collection name + key string).

Refer to a **planner setting** by key when you want its current value. Copy the value for a historical receipt.

```rust
Value::KeyRef("config", "max_retries")
```

## DocRef

Reference to a document (collection name + entity_id).

Link many itineraries to one **arrival guide**. Reading the current revision takes a document lookup.

```rust
Value::DocRef("events", 42)
```

## TableRef

Reference to a table/collection by name.

A **report definition** can point to a collection as a whole without selecting one row.

```rust
Value::TableRef("users")
```

## PageRef

Reference to a physical storage page. Used internally by the storage engine.

A page describes **physical placement**. Choose a logical reference for a booking that must remain identifiable when records move.

## Example: Cross-Model Linking

Store a row that references a graph node and a vector:

```sql
CREATE TABLE host_index (
  ip Text NOT NULL,
  graph_node NodeRef,
  embedding VectorRef,
  document DocRef
)
```

```rust
let host_id = db.row("host_index", vec![
    ("ip", Value::Text("10.0.0.1".into())),
    ("graph_node", Value::NodeRef(node_id)),
    ("embedding", Value::VectorRef(vector_id)),
    ("document", Value::DocRef("logs", doc_id)),
]).save()?;
```

This pattern lets you maintain explicit cross-references between your different data models while keeping them queryable through the universal query engine.
