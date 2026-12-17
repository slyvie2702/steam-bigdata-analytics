"""T9a — Xuất lớp phục vụ (Serving Layer) gọn nhẹ sang SQLite cho Dashboard Streamlit.

Spark đọc kết quả ở data/processed + data/output (hoặc HDFS), chọn lọc các bảng nhỏ cần cho demo,
rồi ghi vào data/serving/steam_serving.db để Dashboard truy vấn < 1 giây mà không cần Spark chạy.
"""
import json
import os
import sqlite3
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.window import Window  # noqa: E402

from src.common.utils import (StageTimer, abs_local, base_parser, get_spark, jpath,  # noqa: E402
                              read_json, resolve_args, write_json)

HISTORY_PER_USER = 30
MARKET_TABLES = ["kpi_summary", "games_by_year", "reviews_by_year", "top_tags", "top_tags_by_reviews",
                 "price_distribution", "rating_distribution", "hours_hist_raw", "hours_hist_log1p", "hours_quantiles",
                 "implicit_score_hist", "recommendation_ratio", "top_rated_games", "most_reviewed_games",
                 "user_activity_dist", "platform_support"]


def to_sqlite(con, name, sdf=None, pdf=None, indexes=()):
    if pdf is None:
        pdf = sdf.toPandas()
    for c in pdf.columns:
        if pdf[c].dtype == object and len(pdf) and isinstance(pdf[c].dropna().iloc[0] if pdf[c].notna().any() else None, (list, tuple)):
            pdf[c] = pdf[c].apply(lambda v: json.dumps(list(v), ensure_ascii=False) if v is not None else None)
        elif pdf[c].dtype == object:
            pdf[c] = pdf[c].apply(lambda v: json.dumps(v.tolist(), ensure_ascii=False) if hasattr(v, "tolist") else
                                  (str(v) if v is not None and not isinstance(v, str) else v))
    pdf.to_sql(name, con, if_exists="replace", index=False, chunksize=50000)
    for cols in indexes:
        con.execute(f"CREATE INDEX IF NOT EXISTS idx_{name}_{'_'.join(cols)} ON {name}({', '.join(cols)})")
    print(f"  {name}: {len(pdf)} dòng", flush=True)
    return len(pdf)


def main():
    p = base_parser("Xuất serving layer SQLite", "data/processed", "data/serving")
    p.add_argument("--model-base", default="data/output", help="Thư mục kết quả mô hình (data/output hoặc HDFS)")
    p.add_argument("--db-name", default="steam_serving.db")
    args = resolve_args(p.parse_args())
    args.model_base = abs_local(args.model_base)
    timer = StageTimer()
    t0 = time.time()
    spark = get_spark("Steam-T9-ExportServing", args.master, args.driver_memory, args.shuffle_partitions,
                      extra={"spark.sql.execution.arrow.pyspark.enabled": "true"})
    IN, MO = args.input_base, args.model_base
    os.makedirs(args.output_base, exist_ok=True)
    db = os.path.join(args.output_base, args.db_name)
    tmp = db + ".tmp"
    if os.path.exists(tmp):
        os.remove(tmp)
    con = sqlite3.connect(tmp)
    counts = {}

    games = spark.read.parquet(jpath(IN, "games_enriched.parquet"))
    rc = spark.read.parquet(jpath(IN, "recommendations_clean.parquet"))
    topn = spark.read.parquet(jpath(MO, "top_n_recommendations.parquet"))
    uc = spark.read.parquet(jpath(MO, "user_clusters.parquet"))
    pop = spark.read.parquet(jpath(MO, "fallback_popular.parquet")).select("app_id", "pop_score")
    fbt = spark.read.parquet(jpath(MO, "fallback_by_tag.parquet"))

    with timer.stage("games"):
        g = (games.join(pop, "app_id", "left")
             .join(fbt.groupBy("app_id").agg(F.max("pop_score").alias("pop_score2")), "app_id", "left")
             .select("app_id", "app_idx", "title", "release_year", "price_final", "positive_ratio", "user_reviews",
                     "rating", F.concat_ws("|", "tags").alias("tags"), "n_reviews_clean",
                     F.round("avg_hours", 2).alias("avg_hours"), F.round("rec_ratio_clean", 4).alias("rec_ratio_clean"),
                     F.round(F.coalesce("pop_score", "pop_score2", F.lit(0.0)), 4).alias("pop_score"),
                     "win", "mac", "linux", "steam_deck"))
        counts["games"] = to_sqlite(con, "games", g, indexes=[("app_id",)])
        gt = games.select("app_id", F.posexplode("tags").alias("tag_pos", "tag"))
        counts["game_tags"] = to_sqlite(con, "game_tags", gt, indexes=[("tag",), ("app_id",)])

    with timer.stage("market_stats"):
        for t in MARKET_TABLES:
            counts["ms_" + t] = to_sqlite(con, "ms_" + t, spark.read.parquet(jpath(MO, "market_stats", f"{t}.parquet")))

    with timer.stage("recommendations"):
        counts["top_n"] = to_sqlite(con, "top_n", topn.select("user_id", "rank", "app_id",
                                                              F.round("predicted_score", 5).alias("predicted_score"), "source"),
                                    indexes=[("user_id",)])
        users = topn.select("user_id").distinct().cache()
        counts["fallback_by_tag"] = to_sqlite(con, "fallback_by_tag",
                                              fbt.select("tag", "rank", "app_id", F.round("pop_score", 4).alias("pop_score")),
                                              indexes=[("tag",)])

    with timer.stage("users"):
        ucs = uc.join(users, "user_id")
        counts["user_clusters"] = to_sqlite(con, "user_clusters", ucs, indexes=[("user_id",)])
        w = Window.partitionBy("user_id").orderBy(F.col("hours").desc(), F.col("app_id"))
        hist = (rc.join(users, "user_id").withColumn("r", F.row_number().over(w)).filter(F.col("r") <= HISTORY_PER_USER)
                .select("user_id", "app_id", F.round("hours", 1).alias("hours"), "is_recommended",
                        F.date_format("date", "yyyy-MM-dd").alias("date")))
        counts["user_history"] = to_sqlite(con, "user_history", hist, indexes=[("user_id",)])
        su = (rc.join(users, "user_id").groupBy("user_id").agg(F.count("*").alias("n_reviews"))
              .join(ucs.select("user_id", "cluster_name"), "user_id", "left")
              .join(topn.groupBy("user_id").agg(F.first("source").alias("main_source")), "user_id"))
        counts["serving_users"] = to_sqlite(con, "serving_users", su, indexes=[("user_id",)])

    with timer.stage("cluster_stats"):
        # Top game được ưa chuộng của từng cụm (toàn bộ dữ liệu)
        cg = (rc.select("user_id", "app_id", "is_recommended").join(uc.select("user_id", "cluster_id"), "user_id")
              .groupBy("cluster_id", "app_id").agg(F.count("*").alias("n_reviews"),
                                                    F.avg(F.col("is_recommended").cast("double")).alias("rec_ratio")))
        wc = Window.partitionBy("cluster_id").orderBy(F.col("n_reviews").desc())
        cg = cg.withColumn("rank", F.row_number().over(wc)).filter("rank <= 15").withColumn("rec_ratio", F.round("rec_ratio", 4))
        counts["cluster_top_games"] = to_sqlite(con, "cluster_top_games", cg)
        # Top tags theo cụm (5 tag đầu của mỗi game)
        ct = (rc.select("user_id", "app_id").join(uc.select("user_id", "cluster_id"), "user_id")
              .join(games.select("app_id", F.posexplode("tags").alias("p", "tag")).filter("p < 5"), "app_id")
              .groupBy("cluster_id", "tag").count())
        ct = ct.withColumn("share", F.round(F.col("count") / F.sum("count").over(Window.partitionBy("cluster_id")), 5))
        ct = ct.withColumn("rank", F.row_number().over(Window.partitionBy("cluster_id").orderBy(F.col("count").desc()))).filter("rank <= 10")
        counts["cluster_top_tags"] = to_sqlite(con, "cluster_top_tags", ct)

    import pandas as pd
    with timer.stage("metrics_tables"):
        km = read_json(os.path.join(args.docs_dir, "metrics_kmeans.json"), {})
        als = read_json(os.path.join(args.docs_dir, "metrics_als.json"), {})
        if km:
            counts["kmeans_sweep"] = to_sqlite(con, "kmeans_sweep", pdf=pd.DataFrame(
                [{k: v for k, v in r.items() if k != "cluster_sizes_desc"} for r in km["sweep"]]))
            counts["cluster_profile"] = to_sqlite(con, "cluster_profile", pdf=pd.DataFrame(
                [{k: v for k, v in r.items() if k != "z_center"} | {f"z_{a}": b for a, b in r["z_center"].items()}
                 for r in km["personas"]]))
        if als:
            counts["als_experiments"] = to_sqlite(con, "als_experiments", pdf=pd.DataFrame(als["experiments"]))
        con.execute("CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT)")
        con.executemany("INSERT INTO meta VALUES (?, ?)", [
            ("built_at", time.strftime("%Y-%m-%d %H:%M:%S")), ("sample_mode", str(args.sample)),
            ("chosen_k", str(km.get("chosen_k", ""))), ("als_best", json.dumps(als.get("best_config", {}), ensure_ascii=False)),
            ("als_active_filter", json.dumps(als.get("active_filter", {}), ensure_ascii=False))])
        con.commit()
    con.execute("VACUUM")
    con.close()
    os.replace(tmp, db)
    size_mb = round(os.path.getsize(db) / 1024 / 1024, 2)
    print(f"[OK] {db}: {size_mb} MB")
    write_json(os.path.join(args.docs_dir, "metrics_serving.json"),
               {"db_path": db, "db_size_mb": size_mb, "tables": counts, "stage_seconds": timer.stages,
                "total_seconds": round(time.time() - t0, 2)})
    spark.stop()


if __name__ == "__main__":
    main()
