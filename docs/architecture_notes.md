# Architecture Notes & Engineering Trade-offs

This document summarizes the key design decisions, performance optimizations, and production trade-offs made across both stages of the telemetry analytics pipeline.

---

## 1. Avoiding Cartesian Row Explosion in Multi-Table Joins

In Stage 1, evaluating 10 heuristic anomaly rules requires combining four datasets:
- `ref_data`: 203.6M rows (`device_id` $\rightarrow$ `household_id`, `dma`)
- `viewing_df`: 34.3M rows (`device_id`, `prog_code`, `event_date`, `event_time`)
- `daily_prog_df`: 13.2M rows (`prog_code`, `title`, `genre`, `air_date`, `air_time`, `Duration`)
- `demo_df`: 358K rows (`household_id`, demographic attributes)

**Naive approach:** Joining `viewing_df` directly with `daily_prog_df` on `prog_code` before aggregation causes a severe many-to-many row explosion (every viewing event multiplies by every airing of that program).

**Implemented strategy:**
1. Pre-aggregate device counts per `household_id` from `ref_data`.
2. Join `viewing_df` $\bowtie$ `ref_data` $\bowtie$ `demo_df` $\bowtie$ `hh_devices_df` and immediately aggregate behavioral rules (`cond2`, `cond3`, `cond5`, `cond8`, `cond9`, `cond10`) down to one row per `prog_code`.
3. Evaluate airing-level rules (`cond1`, `cond6`, `cond7`) directly on `daily_prog_df` and compute the late-night overlap flag (`cond4`) at the `prog_code` level.
4. Perform a lightweight `LEFT JOIN` of the compact `prog_code`-level feature tables back onto `daily_prog_df`.

---

## 2. Deduplication & Sentinel Value Handling

- **Key-Based Deduplication:** Deduplicating `ref_data` on `device_id`, `demo_df` on `household_id`, `daily_prog_df` on `(prog_code, air_date, air_time)`, and `viewing_df` on `(device_id, event_date, event_time)` prevents double-counting in downstream aggregations and ensures deterministic 1:1 dimension joins.
- **Sentinel Coercion (`-1`):** Rather than dropping entire rows when a single field fails integer casting (e.g., malformed `income` or `event_time`), invalid values are mapped to `-1`. Downstream queries filter `>= 0` only on the columns they actually consume, maximizing data retention.

---

## 3. Feature Scaling, One-Hot Encoding & Zero-UDF Distances

- **Min-Max Scaling (`[0, 1]`):** Numerical attributes (`home_market_value`, `net_worth`, `length_residence`, etc.) are scaled to `[0, 1]` in a single distributed aggregation pass. This prevents high-magnitude numerical columns from dominating PCA variance directions and K-Means Euclidean distances, aligning their scale with binary one-hot features.
- **One-Hot Encoding:** Nominal categorical features are encoded as orthogonal binary vectors so distinct categories have uniform pairwise distance ($\sqrt{2}$) instead of arbitrary ordinal distances.
- **Zero-UDF Centroid Distance:** Computing Euclidean distance from each household's 24-dimensional feature vector to its assigned K-Means centroid is implemented entirely via native Spark SQL higher-order functions:
  $$\text{distance} = \sqrt{\sum_{i=1}^{24} (f_i - c_i)^2}$$
  using `zip_with()` and `aggregate()`, avoiding Python UDF serialization/deserialization overhead across JVM–Python worker boundaries.

---

## 4. Statistical Validation via Disjoint Window Subsets

To verify that cluster-level station preferences (`diff_rank`) represent genuine behavioral signals rather than random variance:
1. Households within each cluster are ordered by `distance_to_centroid` using `Window.partitionBy("cluster").orderBy(...)` and `row_number()`.
2. Two largely disjoint subsets (`row_num % 6 == 0` and `row_num % 7 == 0`, overlapping only at multiples of 42) are evaluated alongside the `Full` cluster.
3. Consistent top-ranked stations across `Full`, `6ths`, and `7ths` confirm signal stability.

---

## 5. Streaming Architecture & Production Hardening

- **Broadcast Join in `foreachBatch`:** The static `sixths_subset` dimension table is small enough to fit in executor memory. Wrapping it in `broadcast()` inside `foreachBatch` converts the stream-static join into a map-side broadcast hash join, eliminating network shuffle on the incoming Kafka micro-batch.
- **Incremental State:** Instead of retaining raw Kafka events in memory, each micro-batch is pre-aggregated into compact `(station_num, batch_views)` and `(cluster, station_num, batch_views)` tables before merging into global counters.
- **Known Limitation & Production Migration:** Accumulating state via `unionAll()` + `.cache()` works cleanly for bounded batch runs, but in an unbounded 24/7 stream the Catalyst DAG lineage grows with each trigger and unpersisted intermediate RDDs accumulate. In production, this would be replaced by:
  - Calling `localCheckpoint()` and explicitly `.unpersist()`ing the previous state DataFrame on every trigger, or
  - Persisting incremental counters in **Delta Lake** via `MERGE INTO` / Spark's **RocksDB** state store.