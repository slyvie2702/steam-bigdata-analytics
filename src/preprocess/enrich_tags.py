"""T3b — Bổ sung tags bị thiếu trong games_enriched.parquet bằng dữ liệu SteamSpy đã tải sẵn.

Đầu vào: --input-base/games_enriched.parquet (có thể là HDFS), --tags-file (JSON cục bộ do
src/tools/fetch_steamspy_tags.py tạo). Đầu ra: ghi đè games_enriched.parquet, thêm cột
tags_source ('kaggle' | 'steamspy' | 'none'). Ghi docs/metrics_tags_enrichment.json.
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from src.common.utils import abs_local, base_parser, get_spark, jpath, resolve_args, write_json  # noqa: E402


def main():
    p = base_parser("Bổ sung tags thiếu từ SteamSpy", "data/processed", "data/processed")
    p.add_argument("--tags-file", default="data/external/steamspy_tags_missing.json")
    args = resolve_args(p.parse_args())
    tags_file = abs_local(args.tags_file)
    spark = get_spark("Steam-T3b-EnrichTags", args.master, args.driver_memory, args.shuffle_partitions)
    src = jpath(args.input_base, "games_enriched.parquet")
    ge = spark.read.parquet(src)
    if "tags_source" in ge.columns:
        ge = ge.drop("tags_source")
    ge = ge.localCheckpoint() if not args.input_base.startswith("hdfs") else ge.cache()
    before = {"games": ge.count(), "games_without_tags": ge.filter(F.size("tags") == 0).count()}
    rc_path = jpath(args.input_base, "recommendations_clean.parquet")
    rev = spark.read.parquet(rc_path).groupBy("app_id").count().withColumnRenamed("count", "n_rev")
    share_before = (ge.join(rev, "app_id", "left").agg(
        F.sum(F.when(F.size("tags") == 0, F.coalesce("n_rev", F.lit(0))).otherwise(0)).alias("a"),
        F.sum(F.coalesce("n_rev", F.lit(0))).alias("b")).first())

    cache = json.load(open(tags_file, encoding="utf-8")) if os.path.exists(tags_file) else {}
    rows = [(int(k), v) for k, v in cache.items() if v]
    ext = spark.createDataFrame(rows, T.StructType([T.StructField("app_id", T.IntegerType()),
                                                    T.StructField("ext_tags", T.ArrayType(T.StringType()))])) \
        if rows else spark.createDataFrame([], "app_id int, ext_tags array<string>")
    out = (ge.join(F.broadcast(ext), "app_id", "left")
             .withColumn("tags_source", F.when(F.size("tags") > 0, F.lit("kaggle"))
                         .when(F.size(F.coalesce("ext_tags", F.array().cast("array<string>"))) > 0, F.lit("steamspy"))
                         .otherwise(F.lit("none")))
             .withColumn("tags", F.when(F.size("tags") > 0, F.col("tags"))
                         .otherwise(F.coalesce("ext_tags", F.array().cast("array<string>"))))
             .drop("ext_tags"))
    tmp = jpath(args.output_base, "_games_enriched_tmp")
    out.coalesce(1).write.mode("overwrite").parquet(tmp)
    ge.unpersist()
    # thay thế thư mục đích
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    fs = jvm.org.apache.hadoop.fs.Path(tmp).getFileSystem(conf)
    dst = jpath(args.output_base, "games_enriched.parquet")
    fs.delete(jvm.org.apache.hadoop.fs.Path(dst), True)
    fs.rename(jvm.org.apache.hadoop.fs.Path(tmp), jvm.org.apache.hadoop.fs.Path(dst))
    ge2 = spark.read.parquet(dst)
    by_src = {r["tags_source"]: r["count"] for r in ge2.groupBy("tags_source").count().collect()}
    share_after = (ge2.join(rev, "app_id", "left").agg(
        F.sum(F.when(F.size("tags") == 0, F.coalesce("n_rev", F.lit(0))).otherwise(0)).alias("a"),
        F.sum(F.coalesce("n_rev", F.lit(0))).alias("b")).first())
    m = {"before": before, "after": {"games_without_tags": ge2.filter(F.size("tags") == 0).count(),
                                     "distinct_tags": ge2.select(F.explode("tags")).distinct().count()},
         "tags_source_counts": by_src,
         "review_share_on_games_without_tags_before": round(share_before["a"] / share_before["b"], 5),
         "review_share_on_games_without_tags_after": round(share_after["a"] / share_after["b"], 5),
         "external_source": "SteamSpy API appdetails (community tags, sắp theo số phiếu giảm dần)",
         "tags_file": tags_file}
    print("[TAGS]", m, flush=True)
    write_json(os.path.join(args.docs_dir, "metrics_tags_enrichment.json"), m)
    spark.stop()


if __name__ == "__main__":
    main()
