"""T6 — Phân cụm hành vi game thủ bằng Spark MLlib K-Means (người phụ trách: Phạm Nhật Minh).

Đặc trưng (từ users_features.parquet):
  log1p(total_hours), log1p(num_games), log1p(num_reviews), positive_ratio
  -> VectorAssembler -> StandardScaler(withMean=True, withStd=True) -> KMeans.
Lý do log1p: total_hours / num_games / num_reviews lệch phải cực mạnh (đa số user có 1–2 review
nhưng có user hàng nghìn); nếu không log, K-Means chỉ tách vài user "siêu cày" thành cụm riêng.

Quét k = 2..7: Silhouette (ClusteringEvaluator, khoảng cách Euclid bình phương) + WSSSE (model.summary.trainingCost).
Chọn k: Silhouette cao nhất trong khoảng k >= --min-k-business (mặc định 3, vì k=2 chỉ tách
"ít/nhiều hoạt động" — không đủ để mô tả chân dung game thủ); toàn bộ kết quả k=2..7 vẫn được báo cáo.
Đặt tên cụm tự động bằng cách so tâm cụm (z-score) với các "chân dung" định nghĩa sẵn.
"""
import itertools
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))))

from pyspark.ml import Pipeline  # noqa: E402
from pyspark.ml.clustering import KMeans  # noqa: E402
from pyspark.ml.evaluation import ClusteringEvaluator  # noqa: E402
from pyspark.ml.feature import StandardScaler, VectorAssembler  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from src.common.utils import (StageTimer, base_parser, get_spark, jpath,  # noqa: E402
                              resolve_args, write_json)

FEATS = ["log_total_hours", "log_num_games", "log_num_reviews", "positive_ratio"]
# Chân dung: vector hướng trên không gian z-score (hours, games, reviews, positive)
PERSONAS = {
    "Hardcore Gamer|Game thủ cày cuốc": [1.0, 0.2, 0.3, 0.0],
    "Casual Player|Người chơi giải trí": [-1.0, -0.6, -0.6, 0.2],
    "Game Collector|Nhà sưu tầm game": [-0.2, 1.0, -0.3, 0.0],
    "Active Reviewer|Người đánh giá tích cực": [0.4, 0.4, 1.0, 0.1],
    "Critical Gamer|Game thủ khó tính": [0.0, 0.0, 0.0, -1.0],
    "Enthusiast Explorer|Người khám phá nhiệt huyết": [0.6, 0.6, 0.6, 0.4],
    "Selective Fan|Người chơi chọn lọc": [0.3, -0.6, -0.4, 0.5],
}


def name_clusters(z_centers):
    """Gán tên duy nhất cho mỗi cụm bằng cách tối đa tổng tích vô hướng (duyệt hoán vị, k <= 7)."""
    names = list(PERSONAS)
    k = len(z_centers)
    best, best_s = None, -1e18
    for perm in itertools.permutations(range(len(names)), k):
        s = sum(sum(a * b for a, b in zip(z_centers[i], PERSONAS[names[perm[i]]])) for i in range(k))
        if s > best_s:
            best, best_s = perm, s
    return [names[j] for j in best]


def main():
    p = base_parser("Phân cụm game thủ K-Means", "data/processed", "data/output")
    p.add_argument("--k-values", default="2,3,4,5,6,7")
    p.add_argument("--min-k-business", type=int, default=3)
    p.add_argument("--max-iter", type=int, default=30)
    p.add_argument("--seed", type=int, default=42)
    args = resolve_args(p.parse_args())
    timer = StageTimer()
    t_all = time.time()
    spark = get_spark("Steam-T6-KMeans", args.master, args.driver_memory, args.shuffle_partitions)
    IN, OUT = args.input_base, args.output_base
    m = {"features": FEATS, "scaler": "StandardScaler(withMean=True, withStd=True)",
         "transform": "log1p cho total_hours, num_games, num_reviews; positive_ratio giữ nguyên (0..1)",
         "spark_version": spark.version}

    with timer.stage("1_features"):
        uf = spark.read.parquet(jpath(IN, "users_features.parquet"))
        df = (uf.withColumn("log_total_hours", F.log1p("total_hours"))
                .withColumn("log_num_games", F.log1p("num_games"))
                .withColumn("log_num_reviews", F.log1p("num_reviews"))
                .dropna(subset=FEATS))
        prep = Pipeline(stages=[VectorAssembler(inputCols=FEATS, outputCol="raw_features"),
                                StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True)]).fit(df)
        data = prep.transform(df).select("user_id", "total_hours", "num_games", "num_reviews", "positive_ratio",
                                         "features").cache()
        n = data.count()
        scaler = prep.stages[1]
        m["n_users"] = n
        m["scaler_mean"] = dict(zip(FEATS, [round(x, 5) for x in scaler.mean.toArray()]))
        m["scaler_std"] = dict(zip(FEATS, [round(x, 5) for x in scaler.std.toArray()]))
        prep.write().overwrite().save(jpath(OUT, "kmeans_feature_pipeline"))

    evaluator = ClusteringEvaluator(featuresCol="features", predictionCol="cluster_id", metricName="silhouette",
                                    distanceMeasure="squaredEuclidean")
    sweep, models = [], {}
    for k in [int(x) for x in args.k_values.split(",")]:
        with timer.stage(f"2_kmeans_k{k}"):
            t0 = time.time()
            model = KMeans(k=k, seed=args.seed, maxIter=args.max_iter, featuresCol="features",
                           predictionCol="cluster_id", initMode="k-means||").fit(data)
            fit_s = time.time() - t0
            pred = model.transform(data)
            sil = evaluator.evaluate(pred)
            sizes = sorted([r["count"] for r in pred.groupBy("cluster_id").count().collect()], reverse=True)
            row = {"k": k, "silhouette": round(sil, 5), "wssse": round(model.summary.trainingCost, 2),
                   "iterations": model.summary.numIter, "fit_seconds": round(fit_s, 2),
                   "cluster_sizes_desc": sizes, "min_cluster_share": round(min(sizes) / n, 5),
                   "empty_or_degenerate": (len(sizes) < k) or (min(sizes) / n < 0.005)}
            sweep.append(row)
            models[k] = model
            print("[KMEANS]", row, flush=True)
    m["sweep"] = sweep
    ok = [r for r in sweep if r["k"] >= args.min_k_business and not r["empty_or_degenerate"]] or sweep
    best = max(ok, key=lambda r: r["silhouette"])
    best_k = best["k"]
    global_best = max(sweep, key=lambda r: r["silhouette"])
    m["chosen_k"] = best_k
    m["selection_rule"] = (f"Silhouette cao nhất với k >= {args.min_k_business} và không có cụm < 0.5% số user. "
                           f"Silhouette cao nhất toàn cục: k={global_best['k']} ({global_best['silhouette']}).")

    with timer.stage("3_profile_and_name_clusters"):
        model = models[best_k]
        z_centers = [list(map(float, c)) for c in model.clusterCenters()]
        names = name_clusters(z_centers)
        pred = model.transform(data)
        prof = (pred.groupBy("cluster_id").agg(
            F.count("*").alias("n_users"),
            F.avg("total_hours").alias("mean_total_hours"), F.expr("percentile_approx(total_hours, 0.5, 10000)").alias("median_total_hours"),
            F.avg("num_games").alias("mean_num_games"), F.expr("percentile_approx(num_games, 0.5, 10000)").alias("median_num_games"),
            F.avg("num_reviews").alias("mean_num_reviews"), F.expr("percentile_approx(num_reviews, 0.5, 10000)").alias("median_num_reviews"),
            F.avg("positive_ratio").alias("mean_positive_ratio"), F.expr("percentile_approx(positive_ratio, 0.5, 10000)").alias("median_positive_ratio"))
            .orderBy("cluster_id").collect())
        personas = []
        for r in prof:
            cid = r["cluster_id"]
            en, vi = names[cid].split("|")
            d = {"cluster_id": cid, "cluster_name": en, "cluster_name_vi": vi, "n_users": r["n_users"],
                 "share": round(r["n_users"] / n, 5),
                 "z_center": dict(zip(FEATS, [round(x, 4) for x in z_centers[cid]]))}
            for c in r.asDict():
                if c.startswith(("mean_", "median_")):
                    d[c] = round(float(r[c]), 4)
            personas.append(d)
            print("[PERSONA]", d, flush=True)
        m["personas"] = personas
        m["chosen_model"] = best
        model.write().overwrite().save(jpath(OUT, "kmeans_model"))

    with timer.stage("4_write_user_clusters"):
        name_map = spark.createDataFrame([(p["cluster_id"], p["cluster_name"], p["cluster_name_vi"]) for p in personas],
                                         T.StructType([T.StructField("cluster_id", T.IntegerType()),
                                                       T.StructField("cluster_name", T.StringType()),
                                                       T.StructField("cluster_name_vi", T.StringType())]))
        out = (pred.join(F.broadcast(name_map), "cluster_id")
               .select("user_id", F.col("cluster_id").cast("int"), "cluster_name", "cluster_name_vi",
                       "total_hours", "num_games", "num_reviews", "positive_ratio"))
        out.write.mode("overwrite").parquet(jpath(OUT, "user_clusters.parquet"))
        m["user_clusters_rows"] = spark.read.parquet(jpath(OUT, "user_clusters.parquet")).count()

    m["stage_seconds"] = timer.stages
    m["total_seconds"] = round(time.time() - t_all, 2)
    write_json(os.path.join(args.docs_dir, "metrics_kmeans.json"), m)
    spark.stop()


if __name__ == "__main__":
    main()
