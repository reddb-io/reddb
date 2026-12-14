# Grouped COUNT(*) without a per-row argument

The control is v1.49.2 (`4326d8b4f`). The candidate is `e1b16d9b7`. Both use direct group output and the compact integer counter. The candidate assigns input slots only to aggregates that read a column. A lone COUNT(*) passes an empty input slice for each admitted row.

## SQL latency

The first percentage compares the two pooled medians. The paired percentage is the median of the percentage change within each adjacent before/after pair. Negative values mean the candidate was faster.

| Input rows | Control p50 (ms) | Candidate p50 (ms) | Change in p50 | Paired change |
| ---: | ---: | ---: | ---: | ---: |
| 64 | 0.0847 | 0.0817 | -3.7% | -3.4% |
| 4,096 | 0.5376 | 0.5151 | -4.2% | -3.6% |
| 65,536 | 9.1307 | 8.8194 | -3.4% | -4.2% |
| 524,288 | 69.9719 | 67.4901 | -3.5% | -3.6% |

Median paired change within each fresh process pair:

| Input rows | Trial 1 | Trial 2 | Trial 3 | Trial 4 |
| ---: | ---: | ---: | ---: | ---: |
| 64 | +2.9% | -5.7% | -2.8% | -4.5% |
| 4,096 | -3.7% | -3.7% | -4.8% | -3.2% |
| 65,536 | -2.8% | -11.1% | -4.0% | -4.1% |
| 524,288 | -3.6% | -3.7% | -3.5% | -3.9% |

## Method

The candidate was faster in all four trials at 4,096 rows and above. At 524,288 rows the median SQL call saved 2.48 ms, with trial-level paired changes from −3.9% to −3.5%. At 64 rows the difference between medians was 3.1 µs, and one trial favored the control.

To measure process-to-process variation, a second matrix ran the same v1.49.2 executable on both sides, using the same data and schedule. The median paired changes at 64, 4,096, 65,536 and 524,288 rows were −0.54%, −0.31%, +0.20% and +0.03%, respectively. [Control-versus-control samples](control-vs-control.csv)

On Windows 11 x64, Ryzen 5 3600, Rust 1.100.1, the [probe](../../query/group_output_probe.rs) ran `SELECT user_id, COUNT(*) FROM events GROUP BY user_id` in the embedded SQL runtime, through full result materialization. The 64 integer keys appeared equally often in deterministically shuffled tables. Four fresh process pairs rotated the table sizes and alternated process launch order. For each pair, both builds ran four warm-ups and 32 timed queries on logical CPU 4, alternating which build ran first. The result cache and allocation counters were disabled. Each query validated all group keys and counts outside the timed window. Input setup, network transport and result serialization are outside the timer.

Compile the same probe against each revision using the [standalone release manifest](../group-output-2026-12-06/README.md#reproduction). Run the [latency driver](../../query/count_star_inputs.py) with Python and psutil:

```sh
python bench/query/count_star_inputs.py /path/to/control /path/to/candidate samples.csv --cpu 4
```

[Raw samples](samples.csv)
