"""T4 — Phân tích khám phá dữ liệu (EDA) bằng Spark SQL (người phụ trách: Nguyễn Hữu Đạt).

Đọc 3 bảng Parquet sạch ở --input-base (data/processed hoặc hdfs://.../steam/processed) và ghi
các bảng thống kê thị trường vào --output-base/market_stats/<ten_bang>.parquet
(Phước dùng cho Màn hình 1 của Dashboard). Đồng thời ghi docs/metrics_eda.json.
"""
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from src.common.utils import (StageTimer, base_parser, get_spark, jpath,  # noqa: E402
                              resolve_args, write_json)

QUERIES = {
    # KPI tổng quan
    "kpi_summary": """
        SELECT (SELECT count(*) FROM games) AS total_games,
               (SELECT count(*) FROM games WHERE n_reviews_clean > 0) AS games_with_reviews,
               (SELECT count(*) FROM users_f) AS total_users,
               (SELECT count(*) FROM recs) AS total_reviews,
               (SELECT round(avg(CAST(is_recommended AS DOUBLE)), 5) FROM recs) AS recommended_ratio,
               (SELECT round(sum(hours), 0) FROM recs) AS total_hours,
               (SELECT round(avg(hours), 3) FROM recs) AS avg_hours_per_review,
               (SELECT count(DISTINCT tag) FROM games LATERAL VIEW explode(tags) t AS tag) AS distinct_tags""",
    # Số game phát hành theo năm
    "games_by_year": """
        SELECT release_year, count(*) AS n_games, round(avg(price_final), 3) AS avg_price,
               round(avg(positive_ratio), 3) AS avg_positive_ratio, sum(user_reviews) AS total_user_reviews
        FROM games WHERE release_year IS NOT NULL GROUP BY release_year ORDER BY release_year""",
    # Số review theo năm viết review
    "reviews_by_year": """
        SELECT year, count(*) AS n_reviews, count(DISTINCT user_id) AS n_users,
               round(avg(CAST(is_recommended AS DOUBLE)), 5) AS recommended_ratio, round(avg(hours), 3) AS avg_hours
        FROM recs GROUP BY year ORDER BY year""",
    # Top 25 thể loại/tags
    "top_tags": """
        SELECT tag, count(*) AS n_games, round(avg(positive_ratio), 3) AS avg_positive_ratio,
               round(avg(price_final), 3) AS avg_price, sum(n_reviews_clean) AS n_reviews,
               round(sum(avg_hours * n_reviews_clean) / nullif(sum(CASE WHEN avg_hours IS NOT NULL THEN n_reviews_clean END), 0), 3) AS avg_hours
        FROM games LATERAL VIEW explode(tags) t AS tag
        GROUP BY tag ORDER BY n_games DESC LIMIT 25""",
    # Top 25 tags theo số review (mức độ được người chơi quan tâm)
    "top_tags_by_reviews": """
        SELECT tag, sum(n_reviews_clean) AS n_reviews, count(*) AS n_games,
               round(sum(rec_ratio_clean * n_reviews_clean) / nullif(sum(n_reviews_clean), 0), 5) AS recommended_ratio
        FROM games LATERAL VIEW explode(tags) t AS tag
        GROUP BY tag ORDER BY n_reviews DESC LIMIT 25""",
    # Phân bố giá & tỷ lệ đánh giá tích cực
    "price_distribution": """
        SELECT price_bin, bin_order, count(*) AS n_games, round(avg(positive_ratio), 3) AS avg_positive_ratio,
               sum(n_reviews_clean) AS n_reviews,
               round(sum(rec_ratio_clean * n_reviews_clean) / nullif(sum(n_reviews_clean), 0), 5) AS recommended_ratio
        FROM (SELECT *, CASE WHEN price_final = 0 THEN 'Miễn phí' WHEN price_final < 5 THEN '< $5'
                             WHEN price_final < 10 THEN '$5–10' WHEN price_final < 20 THEN '$10–20'
                             WHEN price_final < 30 THEN '$20–30' WHEN price_final < 50 THEN '$30–50' ELSE '≥ $50' END AS price_bin,
                        CASE WHEN price_final = 0 THEN 0 WHEN price_final < 5 THEN 1 WHEN price_final < 10 THEN 2
                             WHEN price_final < 20 THEN 3 WHEN price_final < 30 THEN 4 WHEN price_final < 50 THEN 5 ELSE 6 END AS bin_order
              FROM games WHERE price_final IS NOT NULL)
        GROUP BY price_bin, bin_order ORDER BY bin_order""",
    "rating_distribution": """
        SELECT rating, count(*) AS n_games, round(avg(positive_ratio), 3) AS avg_positive_ratio,
               round(avg(price_final), 3) AS avg_price, sum(user_reviews) AS user_reviews
        FROM games GROUP BY rating ORDER BY avg_positive_ratio DESC""",
    # Phân bố giờ chơi gốc (bin 20h) -> lệch phải mạnh
    "hours_hist_raw": """
        SELECT CAST(floor(hours / 20) * 20 AS INT) AS bin_start, count(*) AS n
        FROM recs GROUP BY 1 ORDER BY 1""",
    # Phân bố sau log1p (bin 0.25) -> gần chuông, lý do dùng log1p
    "hours_hist_log1p": """
        SELECT CAST(floor(log1p(hours) / 0.25) * 0.25 AS DOUBLE) AS bin_start, count(*) AS n
        FROM recs GROUP BY 1 ORDER BY 1""",
    "hours_quantiles": """
        SELECT round(avg(hours), 3) AS mean, round(stddev(hours), 3) AS std,
               percentile_approx(hours, array(0.1,0.25,0.5,0.75,0.9,0.95,0.99), 10000) AS q_hours,
               round(skewness(hours), 4) AS skew_hours, round(skewness(log1p(hours)), 4) AS skew_log1p_hours,
               round(kurtosis(hours), 4) AS kurt_hours, round(kurtosis(log1p(hours)), 4) AS kurt_log1p_hours,
               sum(CASE WHEN hours >= 999 THEN 1 ELSE 0 END) AS n_near_cap
        FROM recs""",
    "implicit_score_hist": """
        SELECT CAST(floor(implicit_score / 0.25) * 0.25 AS DOUBLE) AS bin_start, is_recommended, count(*) AS n
        FROM recs GROUP BY 1, 2 ORDER BY 1, 2""",
    "recommendation_ratio": """
        SELECT is_recommended, count(*) AS n, round(count(*) / (SELECT count(*) FROM recs), 5) AS ratio,
               round(avg(hours), 3) AS avg_hours, percentile_approx(hours, 0.5, 10000) AS median_hours
        FROM recs GROUP BY is_recommended""",
    "top_rated_games": """
        SELECT app_id, title, release_year, price_final, positive_ratio, user_reviews, rating, n_reviews_clean
        FROM games WHERE user_reviews >= 5000 ORDER BY positive_ratio DESC, user_reviews DESC LIMIT 20""",
    "most_reviewed_games": """
        SELECT app_id, title, release_year, price_final, positive_ratio, n_reviews_clean,
               round(rec_ratio_clean, 4) AS rec_ratio_clean, round(avg_hours, 2) AS avg_hours
        FROM games ORDER BY n_reviews_clean DESC LIMIT 20""",
    "user_activity_dist": """
        SELECT CASE WHEN num_reviews = 1 THEN '1' WHEN num_reviews = 2 THEN '2' WHEN num_reviews <= 4 THEN '3–4'
                    WHEN num_reviews <= 9 THEN '5–9' WHEN num_reviews <= 19 THEN '10–19' WHEN num_reviews <= 49 THEN '20–49'
                    ELSE '≥ 50' END AS reviews_bin,
               min(num_reviews) AS bin_order, count(*) AS n_users, sum(num_reviews) AS n_reviews
        FROM users_f GROUP BY 1 ORDER BY bin_order""",
    "platform_support": """
        SELECT round(avg(CAST(win AS DOUBLE)), 4) AS win, round(avg(CAST(mac AS DOUBLE)), 4) AS mac,
               round(avg(CAST(linux AS DOUBLE)), 4) AS linux, round(avg(CAST(steam_deck AS DOUBLE)), 4) AS steam_deck
        FROM games""",
}


def main():
    p = base_parser("EDA thị trường Steam bằng Spark SQL", "data/processed", "data/output")
    args = resolve_args(p.parse_args())
    timer = StageTimer()
    t0 = time.time()
    spark = get_spark("Steam-T4-EDA", args.master, args.driver_memory, args.shuffle_partitions)
    IN, OUT = args.input_base, args.output_base
    spark.read.parquet(jpath(IN, "users_features.parquet")).createOrReplaceTempView("users_f")
    spark.read.parquet(jpath(IN, "games_enriched.parquet")).createOrReplaceTempView("games")
    spark.read.parquet(jpath(IN, "recommendations_clean.parquet")).select("user_id", "app_id", "hours", "is_recommended", "implicit_score", "year").cache().createOrReplaceTempView("recs")

    result = {}
    for name, sql in QUERIES.items():
        with timer.stage(f"eda_{name}"):
            df = spark.sql(sql)
            df.coalesce(1).write.mode("overwrite").parquet(jpath(OUT, "market_stats", f"{name}.parquet"))
            rows = [r.asDict() for r in spark.read.parquet(jpath(OUT, "market_stats", f"{name}.parquet")).collect()]
            result[name] = rows
            print(f"  {name}: {len(rows)} dòng", flush=True)
    write_json(os.path.join(args.docs_dir, "metrics_eda.json"),
               {"tables": result, "stage_seconds": timer.stages, "total_seconds": round(time.time() - t0, 2),
                "output": jpath(OUT, "market_stats")})
    spark.stop()


if __name__ == "__main__":
    main()
