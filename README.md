# Distributed Telemetry Analytics: Batch ETL, Anomaly Detection & Real-Time Kafka Streaming

End-to-end distributed data engineering project built with **PySpark, Spark SQL, Spark MLlib, and Apache Kafka** on Databricks. It processes **251M+ set-top box (STB) telemetry and reference records** across two stages: large-scale batch ETL with rule-based anomaly detection, and unsupervised behavioral segmentation integrated with real-time Kafka micro-batch analytics.

## Architecture Overview

```text
[Stage 1: Batch Layer — 251M+ Records]
Parquet / CSV (Ref: 203.6M | Events: 34.3M | Schedule: 13.2M | Profiles: 358K)
   ├── Data Cleaning & Deduplication (key-based dedup, type coercion, sentinel handling)
   ├── MapReduce-Style Aggregations (genre explosion, peak-hour regional load, outlier detection)
   ├── Join-Optimized Anomaly Detection (10-rule scoring avoiding Cartesian row explosion)
   └── Distributed Softmax Scoring (pure Spark DataFrame/SQL math without ML libraries)

[Stage 2: ML & Streaming Layer — Kafka + Structured Streaming]
Household Profiles (Parquet) ──► Spark MLlib Pipeline (Min-Max, StringIndexer, OHE, PCA, K-Means k=6)
                                        │ (broadcast static cluster subsets)
Kafka Topic (`view_data`, 50K offsets/trigger) ──► Spark Structured Streaming (`foreachBatch`)
                                        └──► Incremental Stateful Counters + Window `diff_rank` Top-7
```

## Key Engineering Highlights

* **Avoiding Full-Join Row Explosion:** Instead of joining all four tables before rule evaluation (which multiplies 13.2M airing records by 34.3M viewing events), device counts and behavioral flags are pre-aggregated at the `household_id` and `prog_code` levels prior to left-joining onto the schedule table.
* **Zero-UDF Vectorized Distance Calculation:** Computed Euclidean distances from each household's 24-dimensional sparse feature vector to its K-Means centroid using native Spark SQL higher-order functions (`zip_with`, `aggregate`, `sqrt`) instead of Python UDFs.
* **Statistical Validation via Window Functions:** Partitioned each cluster by distance-to-centroid using `Window.partitionBy().orderBy()` (`row_number`) into disjoint validation subsets (`Full`, `6ths`, `7ths`) to verify that cluster-level `diff_rank` signals persist over noise.
* **Scalable Streaming Aggregations (`foreachBatch`):** Consumed live CSV telemetry from Kafka (`maxOffsetsPerTrigger=50000`), applied a `broadcast()` join against pre-computed cluster subsets to eliminate shuffle overhead on the static dimension table, and maintained incremental aggregated counts rather than buffering raw events.

## Visual Cluster Separation (2D PCA)

Projecting the 24-dimensional normalized demographic feature space onto $\mathbb{R}^2$ confirms **6 clearly separated clusters** prior to fitting distributed K-Means ($k=6$):

![PCA 2D Projection](assets/pca_clusters.png)

## Repository Structure

```text
distributed-telemetry-analytics/
├── README.md
├── assets/
│   └── pca_clusters.png                          # 2D PCA projection of household segments
├── notebooks/
│   ├── 01_batch_etl_and_anomaly_detection.ipynb  # Batch ETL, 10-rule anomaly pipeline & Softmax (251M+ rows)
│   └── 02_clustering_and_kafka_streaming.ipynb   # MLlib clustering, Window diff_rank & Kafka streaming
├── sql/
│   └── analytics_queries.sql                     # Equivalent Spark SQL queries (CTEs & Window functions)
└── docs/
    └── architecture_notes.md                     # Engineering trade-offs & production roadmap
```

## Configuration & Reproducibility

Storage paths and Kafka broker settings are externalized via environment variables:

* `TELEMETRY_DATA_ROOT`, `VIEWING_DATA_PATH`, `REF_DATA_PATH`, `DEMOGRAPHIC_PATH`, `STATIC_VIEWING_PATH`
* `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`

Original cluster datasets and the live Kafka broker are not publicly hosted; pre-computed Databricks execution outputs (schemas, row counts, PCA plot, static `diff_rank` tables, and 3 cumulative streaming micro-batches) are preserved inside both notebooks.

## Production Roadmap / Known Trade-offs

* **Streaming State Management:** The current `foreachBatch` prototype accumulates incremental batch totals via `unionAll()` + `.cache()`. For unbounded 24/7 production streams, this would be replaced with `unpersist()` + `localCheckpoint()`, RocksDB state store, or Delta Lake `MERGE` to prevent Spark DAG lineage growth and driver memory pressure.
