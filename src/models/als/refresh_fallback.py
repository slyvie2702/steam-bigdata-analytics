"""T5b — Làm mới phần phụ thuộc tags sau khi bổ sung tags (enrich_tags.py) mà KHÔNG huấn luyện lại ALS.

ALS chỉ học từ (user_idx, app_idx, implicit_score) nên mô hình đã lưu (als_model/) không đổi.
Các phần phụ thuộc tags được tính lại:
  - fallback_by_tag.parquet (top 100 game mỗi tag theo pop_score)
  - các dòng gợi ý nguồn 'Fallback_Tags' trong top_n_recommendations.parquet (người dùng ít lịch sử)
  - baseline 'Baseline_Fallback_Tags' trên đúng tập eval users (tái tạo split bằng cùng seed)
  - kiểm tra định tính 3 người dùng (lịch sử vs Top-5 ALS) + độ nhất quán thể loại trên 2.000 user
Kết quả cập nhật vào docs/metrics_als.json (khóa refresh_after_tag_enrichment).
"""
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))))

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.window import Window  # noqa: E402

from src.common.utils import (StageTimer, base_parser, get_spark, jpath, read_json,  # noqa: E402
                              resolve_args, write_json)
from src.models.als.train_als import als_candidates, ranking_metrics, tag_fallback, topk_excluding_seen  # noqa: E402

K = 10


def main():
    p = base_parser("Làm mới fallback theo tags", "data/processed", "data/output")
    args = resolve_args(p.parse_args())
    timer = StageTimer()
    t_all = time.time()
    spark = get_spark("Steam-T5b-RefreshFallback", args.master, args.driver_memory, args.shuffle_partitions)
    IN, OUT = args.input_base, args.output_base
    mpath = os.path.join(args.docs_dir, "metrics_als.json")
    m = read_json(mpath, {})
    P = m.get("params", {})
    seed = int(P.get("seed", 42))
    min_u = int(P.get("min_user_reviews", 5))
    min_g = int(P.get("min_game_reviews", 10))
    test_ratio = float(P.get("test_ratio", 0.2))
    eval_users_n = int(P.get("eval_users", 20000))
    cands_n = int(P.get("candidates", 200))
    info = {"reason": "games_metadata.json thiếu tags ở 1.244 game (≈50,8% review); đã bổ sung từ SteamSpy"}

    rc = spark.read.parquet(jpath(IN, "recommendations_clean.parquet")).select(
        "user_id", "user_idx", "app_id", "app_idx", "implicit_score", "hours", "is_recommended")
    games = spark.read.parquet(jpath(IN, "games_enriched.parquet"))

    with timer.stage("1_rebuild_fallback_tables"):
        C = rc.agg(F.avg(F.col("is_recommended").cast("double"))).first()[0]
        M_PRIOR = 50.0
        pop = (games.filter(F.col("app_idx").isNotNull() & (F.col("n_reviews_clean") > 0))
               .withColumn("bayes_rec", (F.col("rec_ratio_clean") * F.col("n_reviews_clean") + M_PRIOR * F.lit(C))
                           / (F.col("n_reviews_clean") + M_PRIOR))
               .withColumn("pop_score", (F.col("bayes_rec") * F.log1p("n_reviews_clean")).cast("float"))
               .select("app_id", "app_idx", "title", "tags", "n_reviews_clean", "bayes_rec", "pop_score")).cache()
        games_tags = pop.select("app_idx", "tags")
        wtag = Window.partitionBy("tag").orderBy(F.col("pop_score").desc(), F.col("app_id"))
        fb_by_tag = (pop.select("app_id", "app_idx", "pop_score", "n_reviews_clean", F.explode("tags").alias("tag"))
                     .withColumn("rank", F.row_number().over(wtag)).filter(F.col("rank") <= 100))
        fb_by_tag.write.mode("overwrite").parquet(jpath(OUT, "fallback_by_tag.parquet"))
        fb_by_tag = spark.read.parquet(jpath(OUT, "fallback_by_tag.parquet")).cache()
        info["tags_in_fallback_table"] = fb_by_tag.select("tag").distinct().count()

    with timer.stage("2_refresh_fallback_recommendations"):
        topn = spark.read.parquet(jpath(OUT, "top_n_recommendations.parquet"))
        topn.write.mode("overwrite").parquet(jpath(OUT, "_topn_backup.parquet"))
        topn = spark.read.parquet(jpath(OUT, "_topn_backup.parquet"))
        als_rows = topn.filter(F.col("source") == "ALS").cache()
        fb_user_ids = topn.filter(F.col("source") == "Fallback_Tags").select("user_id").distinct()
        # người dùng có ít nhất 1 dòng Fallback_Tags (cold users) -> tính lại toàn bộ danh sách bằng tags mới
        fb_users = rc.select("user_id", "user_idx").distinct().join(fb_user_ids, "user_id").cache()
        hist = rc.join(fb_users.select("user_idx"), "user_idx").select("user_idx", "app_idx", "implicit_score")
        fb = tag_fallback(hist, games_tags, fb_by_tag).select(
            "user_idx", "app_idx", F.col("rk").cast("int").alias("rank"), F.col("score").cast("float").alias("predicted_score"),
            F.lit("Fallback_Tags").alias("source"))
        fb = fb.join(fb_users, "user_idx").join(F.broadcast(games.select("app_id", "app_idx").filter("app_idx is not null")
                                                             .withColumnRenamed("app_id", "app_id_g")), "app_idx") \
            .select("user_id", "user_idx", "rank", F.col("app_id_g").alias("app_id"), "app_idx", "predicted_score", "source")
        new = als_rows.select("user_id", "user_idx", "rank", "app_id", "app_idx", "predicted_score", "source").unionByName(fb)
        new.repartition(8).write.mode("overwrite").parquet(jpath(OUT, "top_n_recommendations.parquet"))
        out = spark.read.parquet(jpath(OUT, "top_n_recommendations.parquet"))
        info["top_n"] = {"total_rows": out.count(), "total_users": out.select("user_id").distinct().count(),
                         "by_source": {r["source"]: {"rows": r["rows"], "users": r["users"]} for r in
                                       out.groupBy("source").agg(F.count("*").alias("rows"),
                                                                 F.countDistinct("user_id").alias("users")).collect()}}
        print("[TOPN]", info["top_n"], flush=True)

    with timer.stage("3_reevaluate_tags_baseline"):
        g_ok = rc.groupBy("app_idx").count().filter(F.col("count") >= min_g).select("app_idx")
        r1 = rc.join(F.broadcast(g_ok), "app_idx")
        u_ok = r1.groupBy("user_idx").count().filter(F.col("count") >= min_u).select("user_idx")
        active = r1.join(u_ok, "user_idx").select("user_idx", "app_idx", "implicit_score")
        train, test = active.randomSplit([1 - test_ratio, test_ratio], seed=seed)
        train_users = train.select("user_idx").distinct()
        eval_users = (test.select("user_idx").distinct().join(train_users, "user_idx")
                      .orderBy(F.rand(seed)).limit(eval_users_n).cache())
        n_eval = eval_users.count()
        test_eval = test.join(eval_users, "user_idx").select("user_idx", "app_idx")
        train_eval = train.join(eval_users, "user_idx").select("user_idx", "app_idx", "implicit_score")
        n_items = active.select("app_idx").distinct().count()
        res = ranking_metrics(tag_fallback(train_eval, games_tags, fb_by_tag), test_eval, n_eval, n_items)
        old = [e for e in m.get("experiments", []) if e["model"] == "Baseline_Fallback_Tags"]
        info["baseline_fallback_tags_before"] = old[0] if old else None
        info["baseline_fallback_tags_after"] = {"model": "Baseline_Fallback_Tags", **res}
        m["experiments"] = [info["baseline_fallback_tags_after"] if e["model"] == "Baseline_Fallback_Tags" else e
                            for e in m.get("experiments", [])]
        print("[BASELINE tags after]", res, flush=True)

    with timer.stage("4_sanity_check_with_tags"):
        ucount = active.groupBy("user_idx").agg(F.count("*").alias("n"))
        top_active = ucount.orderBy(F.col("n").desc(), F.col("user_idx")).limit(int(P.get("topn_active_users", 50000))).select("user_idx")
        rand_active = (ucount.join(top_active, "user_idx", "left_anti").orderBy(F.rand(seed + 1))
                       .limit(int(P.get("topn_random_users", 20000))).select("user_idx"))
        gt = games.select("app_id", "title", "tags")
        prev_ids = [c["user_id"] for c in m.get("sanity_check", {}).get("examples", [])]
        checks = []
        for uid in prev_ids:
            h = (rc.filter(F.col("user_id") == uid).join(gt, "app_id")
                 .orderBy(F.col("hours").desc()).select("app_id", "title", "hours", "is_recommended", "tags").collect())
            recs_u = (out.filter(F.col("user_id") == uid).join(gt, "app_id").orderBy("rank")
                      .select("rank", "app_id", "title", "predicted_score", "source", "tags").limit(5).collect())
            tag_w = {}
            for x in h:
                for t in (x["tags"] or [])[:5]:
                    tag_w[t] = tag_w.get(t, 0) + 1
            top_tags = [t for t, _ in sorted(tag_w.items(), key=lambda kv: -kv[1])[:5]]
            overlap = [len(set((x["tags"] or [])[:5]) & set(top_tags)) > 0 for x in recs_u]
            checks.append({
                "user_id": int(uid), "num_reviews": len(h), "history_top_tags": top_tags,
                "history_top8_by_hours": [{"title": x["title"], "hours": round(x["hours"], 1),
                                           "recommended": x["is_recommended"], "tags": (x["tags"] or [])[:4]} for x in h[:8]],
                "top5_recommendations": [{"rank": x["rank"], "title": x["title"], "score": round(x["predicted_score"], 4),
                                          "source": x["source"], "tags": (x["tags"] or [])[:4]} for x in recs_u],
                "recs_sharing_top_tag": f"{sum(overlap)}/{len(overlap)}"})
        sample_u = rand_active.orderBy(F.rand(seed + 4)).limit(2000)
        hist_tags = (rc.join(sample_u, "user_idx").join(games_tags, "app_idx")
                     .select("user_idx", F.posexplode("tags").alias("p", "tag")).filter("p < 5")
                     .groupBy("user_idx", "tag").count()
                     .withColumn("r", F.row_number().over(Window.partitionBy("user_idx").orderBy(F.col("count").desc(), "tag")))
                     .filter("r <= 5").select("user_idx", "tag"))
        rec_all = out.join(sample_u, "user_idx") \
            .filter(F.col("source") == "ALS")
        rec_items = rec_all.select("user_idx", "app_idx").distinct()
        rec_tags = rec_all.join(games_tags, "app_idx").select("user_idx", "app_idx", F.posexplode("tags").alias("p", "tag")).filter("p < 5")
        n_rec_items = rec_items.count()
        n_with_tags = rec_items.join(games_tags.filter(F.size("tags") > 0), "app_idx").count()
        n_match = rec_tags.join(hist_tags, ["user_idx", "tag"]).select("user_idx", "app_idx").distinct().count()
        # baseline ngẫu nhiên: tỷ lệ nếu gợi ý là game ngẫu nhiên có tags (để so sánh)
        info["sanity_check_before"] = m.get("sanity_check")
        m["sanity_check"] = {"examples": checks,
                             "genre_consistency_2000_users": {
                                 "recommended_items": n_rec_items, "items_with_tags": n_with_tags,
                                 "items_sharing_top5_profile_tag": n_match,
                                 "ratio": round(n_match / max(n_rec_items, 1), 4)}}
        for c in checks:
            print("[SANITY]", c["user_id"], c["history_top_tags"],
                  [(x["title"], x["tags"]) for x in c["top5_recommendations"]], c["recs_sharing_top_tag"], flush=True)
        print("[CONSISTENCY]", m["sanity_check"]["genre_consistency_2000_users"], flush=True)

    info["stage_seconds"] = timer.stages
    info["total_seconds"] = round(time.time() - t_all, 2)
    m["refresh_after_tag_enrichment"] = info
    if "top_n" in m:
        m["top_n"]["by_source_after_refresh"] = info["top_n"]["by_source"]
    write_json(mpath, m)
    spark.stop()


if __name__ == "__main__":
    main()
