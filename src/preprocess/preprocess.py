"""T3 — Tiền xử lý phân tán bộ dữ liệu Steam bằng PySpark (người phụ trách: Nguyễn Hữu Đạt).

Đầu vào  (--input-base):  games.csv, users.csv, recommendations.csv, games_metadata.json
Đầu ra   (--output-base): recommendations_clean.parquet (partition theo year),
                          users_features.parquet, games_enriched.parquet,
                          user_index_map.parquet, app_index_map.parquet, indexers/
Metrics:  docs/metrics_preprocess.json (số dòng trước/sau, null, trùng lặp, ngoại lai,
          dung lượng raw vs Parquet, thời gian từng bước).

Ví dụ:
  python src/preprocess/preprocess.py --input-base data/raw --output-base data/processed
  spark-submit src/preprocess/preprocess.py --input-base hdfs://namenode:9000/steam/raw \
      --output-base hdfs://namenode:9000/steam/processed --master spark://spark-master:7077
"""
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from pyspark.ml.feature import StringIndexer  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402
from pyspark.sql.window import Window  # noqa: E402

from src.common.utils import (StageTimer, base_parser, get_spark, jpath, mb,  # noqa: E402
                              path_size_bytes, resolve_args, write_json)

# ---------------------------------------------------------------------------
# 1. Lược đồ tường minh (StructType) — tránh inferSchema quét toàn bộ 2 GB dữ liệu
# ---------------------------------------------------------------------------
GAMES_SCHEMA = T.StructType([
    T.StructField("app_id", T.IntegerType()),
    T.StructField("title", T.StringType()),
    T.StructField("date_release", T.DateType()),
    T.StructField("win", T.BooleanType()),
    T.StructField("mac", T.BooleanType()),
    T.StructField("linux", T.BooleanType()),
    T.StructField("rating", T.StringType()),
    T.StructField("positive_ratio", T.IntegerType()),
    T.StructField("user_reviews", T.IntegerType()),
    T.StructField("price_final", T.FloatType()),
    T.StructField("price_original", T.FloatType()),
    T.StructField("discount", T.FloatType()),
    T.StructField("steam_deck", T.BooleanType()),
])
USERS_SCHEMA = T.StructType([
    T.StructField("user_id", T.IntegerType()),
    T.StructField("products", T.IntegerType()),
    T.StructField("reviews", T.IntegerType()),
])
RECS_SCHEMA = T.StructType([
    T.StructField("app_id", T.IntegerType()),
    T.StructField("helpful", T.IntegerType()),
    T.StructField("funny", T.IntegerType()),
    T.StructField("date", T.DateType()),
    T.StructField("is_recommended", T.BooleanType()),
    T.StructField("hours", T.FloatType()),
    T.StructField("user_id", T.IntegerType()),
    T.StructField("review_id", T.IntegerType()),
])
META_SCHEMA = T.StructType([
    T.StructField("app_id", T.IntegerType()),
    T.StructField("description", T.StringType()),
    T.StructField("tags", T.ArrayType(T.StringType())),
])

HOURS_CAP = 1000.0          # Steam xuất giờ chơi tối đa 1000h trong bộ dữ liệu này (giới hạn tự nhiên)
NEG_WEIGHT = 0.2            # trọng số cho review "Not Recommended"


def null_counts(df):
    row = df.select([F.sum(F.col(c).isNull().cast("long")).alias(c) for c in df.columns]).first()
    return {c: int(row[c] or 0) for c in df.columns}


def main():
    p = base_parser("Tiền xử lý dữ liệu Steam bằng PySpark", "data/raw", "data/processed")
    p.add_argument("--recs-partitions", type=int, default=32,
                   help="Số tệp Parquet tối đa mỗi partition year của recommendations_clean")
    args = resolve_args(p.parse_args())
    timer = StageTimer()
    t_all = time.time()
    spark = get_spark("Steam-T3-Preprocess", args.master, args.driver_memory, args.shuffle_partitions)
    IN, OUT = args.input_base, args.output_base
    m = {"input_base": IN, "output_base": OUT, "spark_version": spark.version,
         "params": {"hours_rule": f"0 < hours <= {HOURS_CAP}", "negative_weight": NEG_WEIGHT,
                    "implicit_score": "log1p(hours) * (1.0 if is_recommended else 0.2)"}}

    # ------------------------------------------------------------------ đọc dữ liệu thô
    with timer.stage("1_read_raw_and_profile"):
        games = spark.read.csv(jpath(IN, "games.csv"), header=True, schema=GAMES_SCHEMA, dateFormat="yyyy-MM-dd")
        users = spark.read.csv(jpath(IN, "users.csv"), header=True, schema=USERS_SCHEMA)
        recs = spark.read.csv(jpath(IN, "recommendations.csv"), header=True, schema=RECS_SCHEMA, dateFormat="yyyy-MM-dd")
        meta = spark.read.json(jpath(IN, "games_metadata.json"), schema=META_SCHEMA)
        recs.cache()

        raw = {}
        for name, df in [("games", games), ("users", users), ("recommendations", recs), ("games_metadata", meta)]:
            raw[name] = {"rows": df.count(), "nulls": null_counts(df)}
        raw["recommendations"]["distinct_users"] = recs.select("user_id").distinct().count()
        raw["recommendations"]["distinct_apps"] = recs.select("app_id").distinct().count()
        hs = recs.select(F.min("hours").alias("min"), F.max("hours").alias("max"), F.avg("hours").alias("mean"),
                         F.expr("percentile_approx(hours, array(0.25,0.5,0.75,0.9,0.99,0.999), 10000)").alias("q"),
                         F.avg(F.col("is_recommended").cast("double")).alias("rec_ratio"),
                         F.min("date").alias("date_min"), F.max("date").alias("date_max")).first()
        raw["recommendations"]["hours_stats"] = {
            "min": hs["min"], "max": hs["max"], "mean": round(hs["mean"], 3),
            "p25": hs["q"][0], "median": hs["q"][1], "p75": hs["q"][2], "p90": hs["q"][3],
            "p99": hs["q"][4], "p99.9": hs["q"][5]}
        raw["recommendations"]["recommended_ratio"] = round(hs["rec_ratio"], 5)
        raw["recommendations"]["date_range"] = [str(hs["date_min"]), str(hs["date_max"])]
        raw["games_metadata"]["empty_tags"] = meta.filter(F.size(F.coalesce("tags", F.array())) == 0).count()
        raw["games_metadata"]["empty_description"] = meta.filter(F.coalesce(F.length("description"), F.lit(0)) == 0).count()
        m["raw"] = raw

    # ------------------------------------------------------------------ kiểm tra chất lượng
    with timer.stage("2_quality_audit"):
        audit = {}
        audit["dup_review_id"] = raw["recommendations"]["rows"] - recs.select("review_id").distinct().count()
        audit["dup_user_app_pairs"] = recs.groupBy("user_id", "app_id").count().filter("count > 1").count()
        audit["rows_in_dup_user_app_pairs"] = (recs.groupBy("user_id", "app_id").count()
                                               .filter("count > 1").agg(F.sum("count")).first()[0] or 0)
        audit["hours_null"] = recs.filter(F.col("hours").isNull()).count()
        audit["hours_eq_0"] = recs.filter(F.col("hours") == 0).count()
        audit["hours_lt_0"] = recs.filter(F.col("hours") < 0).count()
        audit["hours_gt_cap"] = recs.filter(F.col("hours") > HOURS_CAP).count()
        audit["hours_eq_cap"] = recs.filter(F.col("hours") == HOURS_CAP).count()
        audit["recs_app_not_in_games"] = recs.join(games.select("app_id"), "app_id", "left_anti").count()
        audit["recs_user_not_in_users"] = recs.select("user_id").distinct().join(users.select("user_id"), "user_id", "left_anti").count()
        audit["dup_game_app_id"] = raw["games"]["rows"] - games.select("app_id").distinct().count()
        audit["dup_user_id"] = raw["users"]["rows"] - users.select("user_id").distinct().count()
        audit["games_without_metadata"] = games.join(meta.select("app_id"), "app_id", "left_anti").count()
        m["quality_audit"] = audit
        print("[AUDIT]", audit, flush=True)

    # ------------------------------------------------------------------ làm sạch recommendations
    with timer.stage("3_clean_recommendations"):
        steps = {"start": raw["recommendations"]["rows"]}
        r = recs.dropna(subset=["user_id", "app_id", "is_recommended", "hours", "date"])
        steps["after_drop_null_keys"] = r.count()
        r = r.filter((F.col("hours") > 0) & (F.col("hours") <= HOURS_CAP))
        steps["after_hours_filter"] = r.count()
        r = r.join(F.broadcast(games.select("app_id").distinct()), "app_id", "left_semi")
        steps["after_valid_app_id"] = r.count()
        # Trùng (user_id, app_id): giữ review mới nhất (date lớn nhất, review_id lớn nhất)
        w = Window.partitionBy("user_id", "app_id").orderBy(F.col("date").desc(), F.col("review_id").desc())
        r = r.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
        r = (r.withColumn("year", F.year("date"))
              .withColumn("implicit_score",
                          (F.log1p("hours") * F.when(F.col("is_recommended"), F.lit(1.0)).otherwise(F.lit(NEG_WEIGHT))).cast("float")))
        r.cache()
        steps["after_dedup_user_app"] = r.count()
        m["cleaning_steps"] = steps
        print("[CLEAN]", steps, flush=True)
        recs.unpersist()

    # ------------------------------------------------------------------ StringIndexer
    with timer.stage("4_string_indexer"):
        # app_idx: Spark ML StringIndexer (≈37 nghìn nhãn, thứ tự frequencyDesc: game nhiều review nhất -> 0)
        r_str = r.select(F.col("app_id").cast("string").alias("app_id_s"))
        app_idx_model = StringIndexer(inputCol="app_id_s", outputCol="app_idx_d", stringOrderType="frequencyDesc").fit(r_str)
        app_idx_model.write().overwrite().save(jpath(OUT, "indexers", "app_indexer"))
        app_map = spark.createDataFrame([(int(l), i) for i, l in enumerate(app_idx_model.labels)], "app_id int, app_idx int")
        # user_idx: ~13,7 triệu nhãn. Thử nghiệm thực tế: StringIndexer.fit + transform với 13,7 triệu nhãn
        # gây "Kryo buffer overflow" rồi "java.lang.OutOfMemoryError: Java heap space" (driver 9 GB) vì toàn bộ
        # bảng nhãn bị gom về driver và broadcast. Vì vậy dùng cách tương đương nhưng phân tán:
        # đếm số review mỗi user -> sắp xếp giảm dần (hòa thì user_id tăng dần) -> row_number - 1.
        # Kết quả giống hệt quy ước frequencyDesc của StringIndexer (idx 0 = user nhiều review nhất).
        ucnt = r.groupBy("user_id").agg(F.count("*").alias("n"))
        user_map = ucnt.select("user_id", (F.row_number().over(Window.orderBy(F.col("n").desc(), F.col("user_id"))) - 1)
                               .cast("int").alias("user_idx"))
        user_map.write.mode("overwrite").parquet(jpath(OUT, "user_index_map.parquet"))
        app_map.write.mode("overwrite").parquet(jpath(OUT, "app_index_map.parquet"))
        user_map = spark.read.parquet(jpath(OUT, "user_index_map.parquet"))
        m["indexer"] = {"num_user_labels": user_map.count(), "num_app_labels": len(app_idx_model.labels),
                        "app_idx_method": "pyspark.ml.feature.StringIndexer(stringOrderType='frequencyDesc')",
                        "user_idx_method": "Frequency-ordered row_number (tương đương StringIndexer frequencyDesc); "
                                           "StringIndexer gốc bị OutOfMemoryError với 13,7 triệu nhãn trên driver 9 GB",
                        "order": "frequencyDesc (idx 0 = user/game có nhiều review nhất)"}

    # ------------------------------------------------------------------ ghi recommendations_clean
    with timer.stage("5_write_recommendations_clean"):
        rc = (r.join(user_map, "user_id").join(F.broadcast(app_map), "app_id")
               .select("user_id", "app_id", F.col("user_idx").cast("int"), F.col("app_idx").cast("int"),
                       F.col("hours").cast("float"), "is_recommended", "implicit_score",
                       F.col("year").cast("int"), "helpful", "funny", "date", "review_id"))
        out_rc = jpath(OUT, "recommendations_clean.parquet")
        (rc.repartition(args.recs_partitions, "year").write.mode("overwrite")
           .partitionBy("year").parquet(out_rc))
        rc = spark.read.parquet(out_rc)
        rows_written = rc.count()
        m["output_rows"] = {"recommendations_clean": rows_written}
        m["clean_recommendations"] = {
            "distinct_users": rc.select("user_id").distinct().count(),
            "distinct_apps": rc.select("app_id").distinct().count(),
            "recommended_ratio": round(rc.agg(F.avg(F.col("is_recommended").cast("double"))).first()[0], 5),
            "implicit_score": {k: (round(v, 4) if v is not None else None) for k, v in rc.agg(
                F.min("implicit_score").alias("min"), F.max("implicit_score").alias("max"),
                F.avg("implicit_score").alias("mean"), F.stddev("implicit_score").alias("std")).first().asDict().items()},
            "rows_by_year": {str(x["year"]): x["count"] for x in rc.groupBy("year").count().orderBy("year").collect()},
        }
        r.unpersist()

    # ------------------------------------------------------------------ users_features
    with timer.stage("6_users_features"):
        uf = (rc.groupBy("user_id", "user_idx")
                .agg(F.sum("hours").cast("float").alias("total_hours"),
                     F.count("*").cast("int").alias("num_reviews"),
                     F.avg(F.col("is_recommended").cast("double")).cast("float").alias("positive_ratio"),
                     F.avg("hours").cast("float").alias("avg_hours_per_game"),
                     F.countDistinct("year").cast("int").alias("active_years"))
                .join(users.select("user_id", F.col("products").alias("products_owned")), "user_id", "left")
                # num_games = số sản phẩm sở hữu trên Steam (users.products); nếu thiếu thì lấy số review
                .withColumn("num_games", F.greatest(F.coalesce("products_owned", F.lit(0)), F.col("num_reviews")).cast("int"))
                .select("user_id", "user_idx", "total_hours", "num_games", "num_reviews", "positive_ratio",
                        "avg_hours_per_game", "active_years"))
        out_uf = jpath(OUT, "users_features.parquet")
        uf.write.mode("overwrite").parquet(out_uf)
        uf = spark.read.parquet(out_uf)
        m["output_rows"]["users_features"] = uf.count()
        m["users_features_summary"] = {c: {k: round(float(v), 3) for k, v in uf.agg(
            F.min(c).alias("min"), F.expr(f"percentile_approx({c}, 0.5, 10000)").alias("median"),
            F.avg(c).alias("mean"), F.max(c).alias("max")).first().asDict().items()}
            for c in ["total_hours", "num_games", "num_reviews", "positive_ratio"]}

    # ------------------------------------------------------------------ games_enriched
    with timer.stage("7_games_enriched"):
        gstats = rc.groupBy("app_id").agg(F.count("*").cast("int").alias("n_reviews_clean"),
                                          F.avg("hours").cast("float").alias("avg_hours"),
                                          F.avg(F.col("is_recommended").cast("double")).cast("float").alias("rec_ratio_clean"))
        ge = (games.dropDuplicates(["app_id"]).filter(F.col("app_id").isNotNull())
                   .join(meta.select("app_id", F.coalesce("tags", F.array().cast("array<string>")).alias("tags"),
                                     F.substring(F.coalesce("description", F.lit("")), 1, 400).alias("description")), "app_id", "left")
                   .join(F.broadcast(app_map), "app_id", "left")
                   .join(gstats, "app_id", "left")
                   .select("app_id", F.col("app_idx").cast("int"), F.trim("title").alias("title"),
                           F.year("date_release").cast("int").alias("release_year"), "date_release",
                           F.col("price_final").cast("float"), F.col("price_original").cast("float"), "discount",
                           F.col("positive_ratio").cast("float"), "user_reviews", "rating",
                           F.coalesce("tags", F.array().cast("array<string>")).alias("tags"), "description",
                           "win", "mac", "linux", "steam_deck",
                           F.coalesce("n_reviews_clean", F.lit(0)).alias("n_reviews_clean"), "avg_hours", "rec_ratio_clean"))
        out_ge = jpath(OUT, "games_enriched.parquet")
        ge.coalesce(1).write.mode("overwrite").parquet(out_ge)
        ge = spark.read.parquet(out_ge)
        m["output_rows"]["games_enriched"] = ge.count()
        m["games_enriched_summary"] = {
            "with_app_idx": ge.filter(F.col("app_idx").isNotNull()).count(),
            "with_tags": ge.filter(F.size("tags") > 0).count(),
            "distinct_tags": ge.select(F.explode("tags")).distinct().count(),
            "free_games": ge.filter(F.col("price_final") == 0).count(),
        }

    # ------------------------------------------------------------------ dung lượng lưu trữ
    with timer.stage("8_storage_sizes"):
        raw_sizes = {f: path_size_bytes(spark, jpath(IN, f)) for f in
                     ["games.csv", "users.csv", "recommendations.csv", "games_metadata.json"]}
        out_sizes = {d: path_size_bytes(spark, jpath(OUT, d)) for d in
                     ["recommendations_clean.parquet", "users_features.parquet", "games_enriched.parquet",
                      "user_index_map.parquet", "app_index_map.parquet"]}
        m["storage"] = {
            "raw_bytes": raw_sizes, "raw_total_mb": mb(sum(raw_sizes.values())),
            "parquet_bytes": out_sizes,
            "parquet_main_tables_total_mb": mb(sum(out_sizes[k] for k in list(out_sizes)[:3])),
            "recommendations_csv_mb": mb(raw_sizes["recommendations.csv"]),
            "recommendations_parquet_mb": mb(out_sizes["recommendations_clean.parquet"]),
            "recommendations_compression_ratio": round(raw_sizes["recommendations.csv"] / max(out_sizes["recommendations_clean.parquet"], 1), 2),
            "note": "recommendations_clean.parquet có thêm 4 cột mới (user_idx, app_idx, implicit_score, year) nhưng vẫn nhỏ hơn CSV nhờ lưu cột + nén Snappy + mã hóa dictionary/RLE.",
        }
        print("[STORAGE]", m["storage"], flush=True)

    m["stage_seconds"] = timer.stages
    m["total_seconds"] = round(time.time() - t_all, 2)
    write_json(os.path.join(args.docs_dir, "metrics_preprocess.json"), m)
    spark.stop()


if __name__ == "__main__":
    main()
