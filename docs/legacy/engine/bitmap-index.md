# Bitmap Index

`CREATE INDEX … USING BITMAP` creates a [hash index](/engine/hash-index.md). It answers `=` and `IN`.

Older versions kept a separate bitmap in memory that no query read. Such an index becomes a hash index when a newer version opens the database.
