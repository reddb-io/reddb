---
"@reddb-io/cli": minor
---

Fill missing time buckets within an explicit query window with `time_bucket_gapfill`. Use `LOCF` to carry the previous observation forward or `INTERPOLATE` to estimate values between observations in each series.
