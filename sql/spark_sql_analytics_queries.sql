-- Distributed Telemetry Analytics — Spark SQL Reference Queries
-- Assumes temporary views registered from the cleaned DataFrames:
-- viewing_df, daily_prog_df, ref_data, demo_df, clustered_df

-- 1. Top-10 Most Watched Content Genres (Array Explosion + Aggregation)
WITH unique_prog_genres AS (
    SELECT DISTINCT prog_code, genres
    FROM daily_prog_df
)
SELECT
    exploded_genre AS genre,
    COUNT(*) AS total_views
FROM viewing_df v
INNER JOIN unique_prog_genres p
    ON v.prog_code = p.prog_code
LATERAL VIEW EXPLODE(p.genres) g AS exploded_genre
WHERE exploded_genre <> ''
GROUP BY exploded_genre
ORDER BY total_views DESC
LIMIT 10;

-- 2. High-Activity Household Detection (>500 Target-Category Events)
WITH target_programs AS (
    SELECT DISTINCT prog_code
    FROM daily_prog_df
    WHERE ARRAY_CONTAINS(genres, 'Crime')
       OR ARRAY_CONTAINS(genres, 'News')
       OR ARRAY_CONTAINS(genres, 'Politics')
)
SELECT
    r.household_id,
    COUNT(*) AS suspicious_views
FROM viewing_df v
INNER JOIN target_programs p
    ON v.prog_code = p.prog_code
INNER JOIN ref_data r
    ON v.device_id = r.device_id
GROUP BY r.household_id
HAVING COUNT(*) > 500
ORDER BY suspicious_views DESC;

-- 3. Regional Peak-Hour Traffic Analysis (18:00–23:00)
SELECT
    r.dma,
    COUNT(*) AS total_prime_time_views
FROM viewing_df v
INNER JOIN ref_data r
    ON v.device_id = r.device_id
WHERE v.event_time BETWEEN 180000 AND 230000
GROUP BY r.dma
ORDER BY total_prime_time_views DESC;

-- 4. Distributed Softmax Regional Ranking (Pure SQL Window Math)
WITH valid_demo AS (
    SELECT household_id, income, net_worth
    FROM demo_df
    WHERE income >= 0 AND net_worth >= 0
),
global_max AS (
    SELECT
        MAX(income) AS max_income,
        MAX(net_worth) AS max_net_worth
    FROM valid_demo
),
dma_scores AS (
    SELECT
        r.dma,
        (AVG(d.income) / g.max_income) + (AVG(d.net_worth) / g.max_net_worth) AS score
    FROM ref_data r
    INNER JOIN valid_demo d
        ON r.household_id = d.household_id
    CROSS JOIN global_max g
    GROUP BY r.dma, g.max_income, g.max_net_worth
),
dma_exp AS (
    SELECT
        dma,
        score,
        EXP(score) AS exp_score
    FROM dma_scores
)
SELECT
    dma,
    ROUND(score, 4) AS score,
    ROUND(exp_score / SUM(exp_score) OVER (), 6) AS softmax_probability
FROM dma_exp
ORDER BY softmax_probability DESC
LIMIT 15;

-- 5. Cluster-Level `diff_rank` Top-7 Stations (CTEs + Analytical Windows)
WITH general_ratings AS (
    SELECT
        station_num,
        COUNT(*) * 100.0 / SUM(COUNT(*)) OVER () AS general_rating
    FROM viewing_df
    GROUP BY station_num
),
cluster_station_counts AS (
    SELECT
        c.cluster,
        v.station_num,
        COUNT(*) AS view_count
    FROM clustered_df c
    INNER JOIN viewing_df v
        ON c.household_id = v.household_id
    GROUP BY c.cluster, v.station_num
),
cluster_ratings AS (
    SELECT
        cluster,
        station_num,
        view_count * 100.0 / SUM(view_count) OVER (PARTITION BY cluster) AS subset_rating
    FROM cluster_station_counts
),
ranked_diff AS (
    SELECT
        cr.cluster,
        cr.station_num,
        ROUND(cr.subset_rating, 4) AS subset_rating,
        ROUND(gr.general_rating, 4) AS general_rating,
        ROUND(cr.subset_rating - gr.general_rating, 4) AS diff_rank,
        ROW_NUMBER() OVER (
            PARTITION BY cr.cluster
            ORDER BY (cr.subset_rating - gr.general_rating) DESC
        ) AS rn
    FROM cluster_ratings cr
    INNER JOIN general_ratings gr
        ON cr.station_num = gr.station_num
)
SELECT
    cluster,
    station_num,
    subset_rating,
    general_rating,
    diff_rank
FROM ranked_diff
WHERE rn <= 7
ORDER BY cluster ASC, diff_rank DESC;