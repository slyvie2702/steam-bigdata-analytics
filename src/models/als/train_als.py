"""T5 — Mô hình gợi ý game cá nhân hóa bằng Spark MLlib ALS (người phụ trách: Nguyễn Lê Đăng Khoa).

Quy trình:
 1. Đọc recommendations_clean.parquet, lọc tập "active" (user >= --min-user-reviews review,
    game >= --min-game-reviews review) — thực hành chuẩn của lọc cộng tác để bỏ nhiễu cực thưa.
 2. Chia train/test 80/20 (seed cố định). So sánh nhiều cấu hình ALS(implicitPrefs=True):
    RMSE (trên implicit_score và trên preference nhị phân) + HitRate@10, Precision@10,
    Recall@10, NDCG@10 trên tập người dùng đánh giá (loại game đã có trong train).
    Có 2 baseline để đối chiếu: Popularity (game phổ biến nhất) và Fallback theo tags.
 3. Chọn cấu hình tốt nhất theo NDCG@10, huấn luyện lại trên toàn bộ tập active, lưu als_model/.
 4. Sinh Top-10 gợi ý cho người dùng active (top hoạt động + mẫu ngẫu nhiên) nguồn 'ALS',
    và Top-10 cho người dùng ít lịch sử (cold-start) nguồn 'Fallback_Tags'.
 5. Lưu fallback_by_tag.parquet, fallback_popular.parquet để Dashboard dùng cho người chơi mới.
 6. Kiểm tra định tính (sanity check) 3 người dùng thật: lịch sử chơi vs Top-5 gợi ý.
"""
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))))

from pyspark.ml.evaluation import RegressionEvaluator  # noqa: E402
from pyspark.ml.recommendation import ALS  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.window import Window  # noqa: E402

from src.common.utils import (StageTimer, base_parser, get_spark, is_remote, jpath,  # noqa: E402
                              resolve_args, write_json)

K = 10
DEFAULT_GRID = "10:0.1:1,20:0.1:10,50:0.1:10,20:0.05:40"


def parse_grid(s):
    out = []
    for item in s.split(","):
        r, reg, a = item.split(":")
        out.append({"rank": int(r), "regParam": float(reg), "alpha": float(a)})
    return out


def topk_excluding_seen(cands, seen, k=K):
    """cands: (user_idx, app_idx, score) ; loại cặp đã thấy trong 'seen' ; giữ top-k theo score."""
    w = Window.partitionBy("user_idx").orderBy(F.col("score").desc(), F.col("app_idx"))
    return (cands.join(seen, ["user_idx", "app_idx"], "left_anti")
                 .withColumn("rk", F.row_number().over(w)).filter(F.col("rk") <= k))


def als_candidates(model, users_df, n):
    return (model.recommendForUserSubset(users_df, n)
            .select("user_idx", F.explode("recommendations").alias("r"))
            .select("user_idx", F.col("r.app_idx").alias("app_idx"), F.col("r.rating").alias("score")))


def ranking_metrics(topk, test_pairs, n_users, n_items_total):
    """topk: (user_idx, app_idx, rk) ; test_pairs: (user_idx, app_idx) chỉ của user đánh giá."""
    n_test = test_pairs.groupBy("user_idx").agg(F.count("*").alias("n_test"))
    hits = topk.join(test_pairs, ["user_idx", "app_idx"])
    per_user = (hits.groupBy("user_idx").agg(F.count("*").alias("n_hits"),
                                             F.sum(1.0 / F.log2(F.col("rk") + 1)).alias("dcg"))
                .join(n_test, "user_idx", "right").fillna({"n_hits": 0, "dcg": 0.0})
                .withColumn("idcg", F.expr(f"aggregate(sequence(1, least(n_test, {K})), 0D, (acc, i) -> acc + 1D / log2(i + 1))"))
                .withColumn("ndcg", F.col("dcg") / F.col("idcg"))
                .withColumn("recall", F.col("n_hits") / F.least(F.col("n_test"), F.lit(K))))
    agg = per_user.agg(F.sum((F.col("n_hits") > 0).cast("int")).alias("hit_users"), F.sum("n_hits").alias("hits"),
                       F.sum("ndcg").alias("ndcg"), F.sum("recall").alias("recall")).first()
    coverage = topk.select("app_idx").distinct().count()
    return {"HitRate@10": round(agg["hit_users"] / n_users, 5), "Precision@10": round(agg["hits"] / (K * n_users), 5),
            "Recall@10": round(agg["recall"] / n_users, 5), "NDCG@10": round(agg["ndcg"] / n_users, 5),
            "catalog_coverage": round(coverage / n_items_total, 5), "eval_users": n_users}


def tag_fallback(history, games_tags, fb_by_tag, k=K, top_tags=3):
    """Gợi ý theo tags: lấy top-N tags trong lịch sử (trọng số implicit_score), chọn game phổ biến
    nhất của các tags đó, loại game đã chơi. history: (user_idx, app_idx, implicit_score)."""
    prof = (history.join(games_tags, "app_idx")
            .select("user_idx", "implicit_score", F.posexplode("tags").alias("tpos", "tag"))
            .filter(F.col("tpos") < 5)              # 5 tag đầu tiên = tag tiêu biểu nhất của game
            .groupBy("user_idx", "tag").agg(F.sum("implicit_score").alias("w")))
    wt = Window.partitionBy("user_idx").orderBy(F.col("w").desc(), F.col("tag"))
    prof = prof.withColumn("trk", F.row_number().over(wt)).filter(F.col("trk") <= top_tags)
    prof = prof.withColumn("w", F.col("w") / F.sum("w").over(Window.partitionBy("user_idx")))
    cands = (prof.join(fb_by_tag, "tag")
             .groupBy("user_idx", "app_idx").agg(F.sum(F.col("w") * F.col("pop_score")).alias("score")))
    return topk_excluding_seen(cands, history.select("user_idx", "app_idx"), k)


def main():
    p = base_parser("Huấn luyện ALS gợi ý game Steam", "data/processed", "data/output")
    p.add_argument("--min-user-reviews", type=int, default=5)
    p.add_argument("--min-game-reviews", type=int, default=10)
    p.add_argument("--test-ratio", type=float, default=0.2)
    p.add_argument("--eval-users", type=int, default=20000)
    p.add_argument("--grid", default=DEFAULT_GRID, help="rank:regParam:alpha,...")
    p.add_argument("--max-iter", type=int, default=10)
    p.add_argument("--topn-active-users", type=int, default=50000, help="Số user hoạt động nhiều nhất được sinh Top-10")
    p.add_argument("--topn-random-users", type=int, default=20000, help="Số user active ngẫu nhiên được sinh Top-10")
    p.add_argument("--cold-users", type=int, default=10000, help="Số user ít lịch sử nhận gợi ý Fallback_Tags")
    p.add_argument("--candidates", type=int, default=200)
    p.add_argument("--seed", type=int, default=42)
    args = resolve_args(p.parse_args())
    timer = StageTimer()
    t_all = time.time()
    spark = get_spark("Steam-T5-ALS", args.master, args.driver_memory, args.shuffle_partitions)
    IN, OUT = args.input_base, args.output_base
    ckpt = jpath(OUT, "_checkpoints") if is_remote(OUT) else os.path.join(OUT, "_checkpoints")
    spark.sparkContext.setCheckpointDir(ckpt)
    m = {"params": {k: v for k, v in vars(args).items() if k not in ("master",)}, "spark_version": spark.version}

    # --------------------------------------------------------------- 1. dữ liệu & lọc active
    with timer.stage("1_load_and_active_filter"):
        rc = spark.read.parquet(jpath(IN, "recommendations_clean.parquet")).select(
            "user_id", "user_idx", "app_id", "app_idx", "implicit_score", "hours", "is_recommended")
        games = spark.read.parquet(jpath(IN, "games_enriched.parquet"))
        full_rows = rc.count()
        g_ok = rc.groupBy("app_idx").count().filter(F.col("count") >= args.min_game_reviews).select("app_idx")
        r1 = rc.join(F.broadcast(g_ok), "app_idx")
        u_ok = r1.groupBy("user_idx").count().filter(F.col("count") >= args.min_user_reviews).select("user_idx")
        active = r1.join(u_ok, "user_idx").select("user_idx", "app_idx", "implicit_score").cache()
        n_active = active.count()
        n_au = active.select("user_idx").distinct().count()
        n_ag = active.select("app_idx").distinct().count()
        m["active_filter"] = {
            "rule": f"game >= {args.min_game_reviews} review, sau đó user >= {args.min_user_reviews} review",
            "full_rows": full_rows, "full_users": rc.select("user_idx").distinct().count(),
            "full_games": rc.select("app_idx").distinct().count(),
            "games_kept": g_ok.count(), "active_rows": n_active, "active_users": n_au, "active_games": n_ag,
            "row_retention": round(n_active / full_rows, 5),
            "matrix_density": n_active / (n_au * n_ag)}
        print("[ACTIVE]", m["active_filter"], flush=True)

    # --------------------------------------------------------------- 2. train/test
    with timer.stage("2_split"):
        train, test = active.randomSplit([1 - args.test_ratio, args.test_ratio], seed=args.seed)
        train = train.cache()
        test = test.cache()
        n_train, n_test = train.count(), test.count()
        train_users = train.select("user_idx").distinct()
        eval_users = (test.select("user_idx").distinct().join(train_users, "user_idx")
                      .orderBy(F.rand(args.seed)).limit(args.eval_users).cache())
        n_eval = eval_users.count()
        test_eval = test.join(eval_users, "user_idx").select("user_idx", "app_idx").cache()
        train_eval = train.join(eval_users, "user_idx").select("user_idx", "app_idx", "implicit_score").cache()
        test_eval.count(), train_eval.count()
        m["split"] = {"train_rows": n_train, "test_rows": n_test, "eval_users": n_eval,
                      "eval_test_pairs": test_eval.count(), "seed": args.seed}
        print("[SPLIT]", m["split"], flush=True)

    # --------------------------------------------------------------- 3. bảng fallback (popularity & tags)
    with timer.stage("3_fallback_tables"):
        C = rc.agg(F.avg(F.col("is_recommended").cast("double"))).first()[0]
        M_PRIOR = 50.0
        pop = (games.filter(F.col("app_idx").isNotNull() & (F.col("n_reviews_clean") > 0))
               .withColumn("bayes_rec", (F.col("rec_ratio_clean") * F.col("n_reviews_clean") + M_PRIOR * F.lit(C))
                           / (F.col("n_reviews_clean") + M_PRIOR))
               .withColumn("pop_score", (F.col("bayes_rec") * F.log1p("n_reviews_clean")).cast("float"))
               .select("app_id", "app_idx", "title", "tags", "n_reviews_clean", "bayes_rec", "pop_score"))
        pop = pop.cache()
        games_tags = pop.select("app_idx", "tags")
        wtag = Window.partitionBy("tag").orderBy(F.col("pop_score").desc())
        fb_by_tag = (pop.select("app_id", "app_idx", "pop_score", "n_reviews_clean", F.explode("tags").alias("tag"))
                     .withColumn("rank", F.row_number().over(wtag)).filter(F.col("rank") <= 100))
        fb_by_tag.write.mode("overwrite").parquet(jpath(OUT, "fallback_by_tag.parquet"))
        fb_by_tag = spark.read.parquet(jpath(OUT, "fallback_by_tag.parquet")).cache()
        (pop.orderBy(F.col("pop_score").desc()).limit(500).withColumn("rank", F.monotonically_increasing_id() + 1)
            .write.mode("overwrite").parquet(jpath(OUT, "fallback_popular.parquet")))
        m["fallback"] = {"global_recommended_ratio": round(C, 5), "bayes_prior_m": M_PRIOR,
                         "pop_score": "bayes_rec * log1p(n_reviews_clean), bayes_rec=(pos + m*C)/(n + m)",
                         "tags_in_fallback_table": fb_by_tag.select("tag").distinct().count()}

    n_items = n_ag
    results = []
    # --------------------------------------------------------------- 4. baselines
    with timer.stage("4_baselines"):
        top_pop = (train.groupBy("app_idx").count().orderBy(F.col("count").desc()).limit(args.candidates)
                   .select("app_idx", F.col("count").cast("double").alias("score")))
        cand = eval_users.crossJoin(F.broadcast(top_pop))
        res = ranking_metrics(topk_excluding_seen(cand, train_eval.select("user_idx", "app_idx")), test_eval, n_eval, n_items)
        results.append({"model": "Baseline_Popularity", **res})
        print("[BASELINE pop]", res, flush=True)
        res = ranking_metrics(tag_fallback(train_eval, games_tags, fb_by_tag), test_eval, n_eval, n_items)
        results.append({"model": "Baseline_Fallback_Tags", **res})
        print("[BASELINE tags]", res, flush=True)

    # --------------------------------------------------------------- 5. so sánh cấu hình ALS
    best = None
    ev_rmse = RegressionEvaluator(metricName="rmse", labelCol="implicit_score", predictionCol="prediction")
    ev_rmse_bin = RegressionEvaluator(metricName="rmse", labelCol="pref", predictionCol="prediction")
    for i, cfg in enumerate(parse_grid(args.grid)):
        name = f"ALS_r{cfg['rank']}_reg{cfg['regParam']}_a{cfg['alpha']:g}"
        with timer.stage(f"5_{i}_{name}"):
            als = ALS(userCol="user_idx", itemCol="app_idx", ratingCol="implicit_score", implicitPrefs=True,
                      coldStartStrategy="drop", nonnegative=True, maxIter=args.max_iter, seed=args.seed,
                      checkpointInterval=5, **cfg)
            t0 = time.time()
            model = als.fit(train)
            model.userFactors.count()
            fit_s = round(time.time() - t0, 2)
            pred = model.transform(test).withColumn("pref", F.lit(1.0)).cache()
            rmse = ev_rmse.evaluate(pred)
            rmse_bin = ev_rmse_bin.evaluate(pred)
            pred.unpersist()
            t1 = time.time()
            topk = topk_excluding_seen(als_candidates(model, eval_users, args.candidates),
                                       train_eval.select("user_idx", "app_idx"))
            res = ranking_metrics(topk, test_eval, n_eval, n_items)
            row = {"model": name, **cfg, "maxIter": args.max_iter, "fit_seconds": fit_s,
                   "eval_seconds": round(time.time() - t1, 2),
                   "RMSE_implicit_score": round(rmse, 5), "RMSE_binary_pref": round(rmse_bin, 5), **res}
            results.append(row)
            print("[ALS]", row, flush=True)
            if best is None or row["NDCG@10"] > best["NDCG@10"]:
                best = row
    m["experiments"] = results
    m["best_config"] = best
    m["selection_criterion"] = "NDCG@10 cao nhất trên eval users (RMSE chỉ tham khảo vì mô hình implicit dự đoán mức ưa thích 0..1, không phải implicit_score)"
    train.unpersist()
    test.unpersist()

    # --------------------------------------------------------------- 6. huấn luyện lại mô hình tốt nhất trên toàn bộ active
    with timer.stage("6_final_fit_all_active"):
        cfg = {k: best[k] for k in ("rank", "regParam", "alpha")}
        final = ALS(userCol="user_idx", itemCol="app_idx", ratingCol="implicit_score", implicitPrefs=True,
                    coldStartStrategy="drop", nonnegative=True, maxIter=args.max_iter, seed=args.seed,
                    checkpointInterval=5, **cfg).fit(active)
        final.write().overwrite().save(jpath(OUT, "als_model"))
        m["final_model"] = {**cfg, "maxIter": args.max_iter, "trained_on_rows": n_active,
                            "user_factors": final.userFactors.count(), "item_factors": final.itemFactors.count(),
                            "path": jpath(OUT, "als_model")}

    # --------------------------------------------------------------- 7. sinh Top-10 (ALS + Fallback_Tags)
    with timer.stage("7_generate_topn"):
        ucount = active.groupBy("user_idx").agg(F.count("*").alias("n"))
        top_active = ucount.orderBy(F.col("n").desc(), F.col("user_idx")).limit(args.topn_active_users).select("user_idx")
        rand_active = (ucount.join(top_active, "user_idx", "left_anti").orderBy(F.rand(args.seed + 1))
                       .limit(args.topn_random_users).select("user_idx"))
        target = top_active.union(rand_active).cache()
        n_target = target.count()
        seen_all = rc.select("user_idx", "app_idx")
        als_top = topk_excluding_seen(als_candidates(final, target, args.candidates),
                                      seen_all.join(target, "user_idx")).select(
            "user_idx", "app_idx", F.col("rk").alias("rank"), F.col("score").alias("predicted_score"),
            F.lit("ALS").alias("source")).cache()
        n_als = als_top.count()
        # Bổ sung bằng fallback nếu sau khi loại game đã chơi còn < 10 game
        short = als_top.groupBy("user_idx").count().filter(F.col("count") < K).select("user_idx")
        target_short = target.join(als_top.select("user_idx").distinct(), "user_idx", "left_anti").union(short)
        n_short = target_short.count()

        # Người dùng ít lịch sử (không thuộc tập active) -> Fallback_Tags
        cold = (rc.select("user_idx").distinct().join(ucount.select("user_idx"), "user_idx", "left_anti")
                .orderBy(F.rand(args.seed + 2)).limit(args.cold_users))
        fb_users = cold.union(target_short).distinct().cache()
        hist = rc.join(fb_users, "user_idx").select("user_idx", "app_idx", "implicit_score")
        fb = tag_fallback(hist, games_tags, fb_by_tag).select(
            "user_idx", "app_idx", F.col("rk").alias("rank"), F.col("score").alias("predicted_score"),
            F.lit("Fallback_Tags").alias("source"))
        # Ghép: ALS trước, nếu thiếu thì nối thêm fallback (đánh lại rank)
        allrec = als_top.unionByName(fb.join(als_top.select("user_idx", "app_idx"), ["user_idx", "app_idx"], "left_anti"))
        w = Window.partitionBy("user_idx").orderBy(F.when(F.col("source") == "ALS", 0).otherwise(1), F.col("rank"))
        allrec = allrec.withColumn("rank", F.row_number().over(w)).filter(F.col("rank") <= K)
        umap = rc.select("user_id", "user_idx").distinct()
        amap = games.select("app_id", "app_idx").filter(F.col("app_idx").isNotNull())
        out = (allrec.join(umap, "user_idx").join(F.broadcast(amap), "app_idx")
               .select("user_id", "user_idx", F.col("rank").cast("int"), "app_id", "app_idx",
                       F.col("predicted_score").cast("float"), "source"))
        out.repartition(8).write.mode("overwrite").parquet(jpath(OUT, "top_n_recommendations.parquet"))
        out = spark.read.parquet(jpath(OUT, "top_n_recommendations.parquet"))
        by_src = {r["source"]: {"rows": r["rows"], "users": r["users"]} for r in
                  out.groupBy("source").agg(F.count("*").alias("rows"), F.countDistinct("user_id").alias("users")).collect()}
        m["top_n"] = {"target_active_users": n_target, "als_rows_before_fill": n_als,
                      "users_needing_fill": n_short, "cold_start_users": args.cold_users,
                      "total_rows": out.count(), "total_users": out.select("user_id").distinct().count(),
                      "by_source": by_src}
        print("[TOPN]", m["top_n"], flush=True)

    # --------------------------------------------------------------- 8. sanity check định tính
    with timer.stage("8_sanity_check"):
        gt = games.select("app_id", "title", "tags", "positive_ratio", "price_final")
        cand_users = (ucount.filter((F.col("n") >= 10) & (F.col("n") <= 40)).join(rand_active, "user_idx")
                      .orderBy(F.rand(args.seed + 3)).limit(3).collect())
        checks = []
        for cu in cand_users:
            uidx = cu["user_idx"]
            h = (rc.filter(F.col("user_idx") == uidx).join(gt, "app_id")
                 .orderBy(F.col("hours").desc()).select("app_id", "title", "hours", "is_recommended", "tags").collect())
            recs_u = (out.filter(F.col("user_idx") == uidx).join(gt, "app_id").orderBy("rank")
                      .select("rank", "app_id", "title", "predicted_score", "source", "tags").limit(5).collect())
            tag_w = {}
            for x in h:
                for t in (x["tags"] or [])[:5]:
                    tag_w[t] = tag_w.get(t, 0) + 1
            top_tags = [t for t, _ in sorted(tag_w.items(), key=lambda kv: -kv[1])[:5]]
            overlap = [len(set((x["tags"] or [])[:5]) & set(top_tags)) > 0 for x in recs_u]
            checks.append({
                "user_id": int(rc.filter(F.col("user_idx") == uidx).select("user_id").first()[0]),
                "num_reviews": len(h), "history_top_tags": top_tags,
                "history_top8_by_hours": [{"title": x["title"], "hours": round(x["hours"], 1),
                                           "recommended": x["is_recommended"], "tags": (x["tags"] or [])[:4]} for x in h[:8]],
                "top5_recommendations": [{"rank": x["rank"], "title": x["title"], "score": round(x["predicted_score"], 4),
                                          "source": x["source"], "tags": (x["tags"] or [])[:4]} for x in recs_u],
                "recs_sharing_top_tag": f"{sum(overlap)}/{len(overlap)}"})
        # Độ nhất quán thể loại trên 2.000 user ngẫu nhiên: % game gợi ý chia sẻ >=1 tag (trong 5 tag đầu)
        sample_u = rand_active.orderBy(F.rand(args.seed + 4)).limit(2000)
        hist_tags = (rc.join(sample_u, "user_idx").join(games_tags, "app_idx")
                     .select("user_idx", F.posexplode("tags").alias("p", "tag")).filter("p < 5")
                     .groupBy("user_idx", "tag").count()
                     .withColumn("r", F.row_number().over(Window.partitionBy("user_idx").orderBy(F.col("count").desc(), "tag")))
                     .filter("r <= 5").select("user_idx", "tag"))
        rec_tags = (out.join(sample_u, "user_idx").filter(F.col("source") == "ALS").join(games_tags, "app_idx")
                    .select("user_idx", "app_idx", F.posexplode("tags").alias("p", "tag")).filter("p < 5"))
        n_rec_items = rec_tags.select("user_idx", "app_idx").distinct().count()
        n_match = rec_tags.join(hist_tags, ["user_idx", "tag"]).select("user_idx", "app_idx").distinct().count()
        m["sanity_check"] = {"examples": checks,
                             "genre_consistency_2000_users": {
                                 "recommended_items": n_rec_items, "items_sharing_top5_profile_tag": n_match,
                                 "ratio": round(n_match / max(n_rec_items, 1), 4)}}
        for c in checks:
            print("[SANITY]", c["user_id"], c["history_top_tags"], [x["title"] for x in c["top5_recommendations"]], flush=True)

    m["stage_seconds"] = timer.stages
    m["total_seconds"] = round(time.time() - t_all, 2)
    write_json(os.path.join(args.docs_dir, "metrics_als.json"), m)
    spark.stop()


if __name__ == "__main__":
    main()
