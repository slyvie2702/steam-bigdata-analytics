"""Benchmark: Apache Spark + Parquet (HDFS/local) vs MongoDB (NoSQL dạng document) trên dữ liệu Steam thật.

Workload:
  0. Nạp dữ liệu & dung lượng lưu trữ (CSV thô vs Parquet Snappy vs MongoDB WiredTiger + index)
  1. Q1 – Point lookup (OLTP): toàn bộ review của 1 user_id
  2. Q2 – Lọc bán cấu trúc: game có tag X và positive_ratio >= 80
  3. Q3 – Tổng hợp lớn (OLAP): group by app_id -> số review, giờ chơi TB, tỷ lệ khuyến nghị, top 20
  4. Q4 – Join + tổng hợp: recommendations ⋈ games -> theo năm phát hành
Mỗi truy vấn: 1 lần warm-up + N lần đo (mặc định 3), lấy trung bình; kết quả 2 hệ thống được đối chiếu
để bảo đảm cùng một đáp án. Kết quả: docs/metrics_benchmark_nosql.json + docs/figures/benchmark_spark_vs_mongodb.png

Ví dụ (tự khởi động mongod portable):
  python src/benchmark/benchmark_spark_vs_mongo.py --sizes 500000,2000000 \
      --mongod-bin /workspace/tools/mongodb/bin/mongod --mongo-dbpath data/mongo_data
Docker: docker compose up -d mongodb  rồi chạy với --mongo-uri mongodb://localhost:27017
"""
import argparse
import json
import os
import platform
import shutil
import statistics
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import pandas as pd  # noqa: E402
from pymongo import ASCENDING, MongoClient  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from src.common.utils import ROOT, abs_local, get_spark, mb, write_json  # noqa: E402


def dir_size(path):
    if os.path.isfile(path):
        return os.path.getsize(path)
    tot = 0
    for dp, _, fs in os.walk(path):
        for f in fs:
            if not f.endswith(".crc") and not f.startswith("_SUCCESS"):
                tot += os.path.getsize(os.path.join(dp, f))
    return tot


def timeit(fn, runs):
    fn()  # warm-up
    ts, out = [], None
    for _ in range(runs):
        t0 = time.perf_counter()
        out = fn()
        ts.append((time.perf_counter() - t0) * 1000)
    return round(statistics.mean(ts), 2), [round(t, 2) for t in ts], out


def hardware():
    cpu = ""
    try:
        with open("/proc/cpuinfo") as f:
            for line in f:
                if line.startswith("model name"):
                    cpu = line.split(":", 1)[1].strip()
                    break
    except OSError:
        cpu = platform.processor()
    ram = 0
    try:
        with open("/proc/meminfo") as f:
            ram = round(int(f.readline().split()[1]) / 1024 / 1024, 1)
    except OSError:
        pass
    return {"cpu": cpu, "cores": os.cpu_count(), "ram_gb": ram, "os": platform.platform(), "python": platform.python_version()}


def main():
    state = {"mongod": None, "uri": None}
    try:
        run_benchmark(state)
    finally:
        if state["mongod"] is not None and state["mongod"].poll() is None:
            try:
                MongoClient(state["uri"], serverSelectionTimeoutMS=3000).admin.command("shutdown")
            except Exception:
                pass
            try:
                state["mongod"].wait(timeout=60)
            except Exception:
                state["mongod"].terminate()
            print("[OK] Đã dừng mongod")


def run_benchmark(state):
    p = argparse.ArgumentParser()
    p.add_argument("--processed", default="data/processed")
    p.add_argument("--work-dir", default="data/benchmark")
    p.add_argument("--sizes", default="500000,2000000")
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--tag", default="RPG")
    p.add_argument("--mongo-uri", default="mongodb://127.0.0.1:27017")
    p.add_argument("--mongod-bin", default=None, help="Nếu đặt, script tự khởi động/dừng mongod portable")
    p.add_argument("--mongo-dbpath", default="data/mongo_data")
    p.add_argument("--mongo-cache-gb", default="2")
    p.add_argument("--driver-memory", default="6g")
    p.add_argument("--docs-dir", default="docs")
    a = p.parse_args()
    processed, work, docs = abs_local(a.processed), abs_local(a.work_dir), abs_local(a.docs_dir)
    os.makedirs(work, exist_ok=True)
    os.makedirs(os.path.join(docs, "figures"), exist_ok=True)

    mongod = None
    if a.mongod_bin:
        dbp = abs_local(a.mongo_dbpath)
        shutil.rmtree(dbp, ignore_errors=True)
        os.makedirs(dbp, exist_ok=True)
        port = a.mongo_uri.rsplit(":", 1)[-1].split("/")[0]
        mongod = subprocess.Popen([a.mongod_bin, "--dbpath", dbp, "--port", port, "--bind_ip", "127.0.0.1",
                                   "--wiredTigerCacheSizeGB", a.mongo_cache_gb, "--quiet",
                                   "--logpath", os.path.join(dbp, "mongod.log")])
        state["mongod"], state["uri"] = mongod, a.mongo_uri
        for _ in range(60):
            if mongod.poll() is not None:
                raise SystemExit(f"mongod thoát sớm (mã {mongod.returncode}), xem {dbp}/mongod.log")
            try:
                MongoClient(a.mongo_uri, serverSelectionTimeoutMS=500).admin.command("ping")
                break
            except Exception:
                time.sleep(0.5)
    client = MongoClient(a.mongo_uri, serverSelectionTimeoutMS=20000)
    mongo_version = client.server_info()["version"]
    db = client["steam_bench"]

    spark = get_spark("Steam-Benchmark", "local[*]", a.driver_memory, 16)
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    report = {"hardware": hardware(), "versions": {"spark": spark.version, "mongodb": mongo_version,
                                                   "pymongo": __import__("pymongo").version},
              "methodology": {
                  "summary": ("Cùng một tập con dữ liệu thật (recommendations_clean + games_enriched) được nạp vào Parquet "
                              "(Spark) và MongoDB; mỗi truy vấn chạy 1 lần warm-up rồi đo trung bình "
                              f"{a.runs} lần, cả hai trên cùng máy, kết quả được đối chiếu cho khớp nhau."),
                  "spark": "Spark local[*] đọc Parquet Snappy mỗi lần truy vấn (spark.read.parquet ... collect()), không cache DataFrame.",
                  "mongodb": (f"mongod {mongo_version} (WiredTiger, snappy, cache {a.mongo_cache_gb} GB) — index: user_id, app_id "
                              "trên recommendations; app_id, (tags, positive_ratio) multikey trên games."),
                  "excluded": "Không tính thời gian khởi động SparkSession / kết nối MongoDB.",
                  "runs": a.runs, "tag_filter": a.tag},
              "results": {}}

    games_sdf = spark.read.parquet(os.path.join(processed, "games_enriched.parquet")).select(
        "app_id", "title", "release_year", "price_final", "positive_ratio", "user_reviews", "rating", "tags")
    games_pq = os.path.join(work, "games.parquet")
    games_sdf.write.mode("overwrite").parquet(games_pq)
    games_pdf = pd.read_parquet(games_pq)
    games_docs = []
    for r in games_pdf.to_dict("records"):
        r["tags"] = list(r["tags"]) if r["tags"] is not None else []
        games_docs.append({k: (None if (isinstance(v, float) and v != v) else
                               (int(v) if hasattr(v, "item") and isinstance(v.item(), int) else
                                (float(v) if hasattr(v, "item") else v))) for k, v in r.items()})
    rc = spark.read.parquet(os.path.join(processed, "recommendations_clean.parquet")).select(
        "review_id", "user_id", "app_id", "hours", "is_recommended", "helpful", "funny",
        F.date_format("date", "yyyy-MM-dd").alias("date"), "year")
    max_n = max(int(s) for s in a.sizes.split(","))
    # Tập con xác định: các review có review_id nhỏ nhất (review_id gán ngẫu nhiên theo người dùng trong bộ gốc)
    base = rc.orderBy("review_id").limit(max_n)
    base_pq = os.path.join(work, f"recs_{max_n}_base.parquet")
    base.write.mode("overwrite").parquet(base_pq)

    for n in [int(s) for s in a.sizes.split(",")]:
        key = f"{n:,}".replace(",", ".")
        print(f"\n===== Kích thước {key} dòng =====", flush=True)
        sub_pdf = pd.read_parquet(base_pq).sort_values("review_id").head(n).reset_index(drop=True)
        csv_path = os.path.join(work, f"recs_{n}.csv")
        sub_pdf.to_csv(csv_path, index=False)
        pq_path = os.path.join(work, f"recs_{n}.parquet")
        # --- ingestion Spark: CSV -> Parquet
        t0 = time.perf_counter()
        (spark.read.csv(csv_path, header=True, inferSchema=False,
                        schema="review_id int, user_id int, app_id int, hours float, is_recommended boolean, helpful int, "
                               "funny int, date string, year int")
         .write.mode("overwrite").parquet(pq_path))
        spark_ingest = time.perf_counter() - t0
        # --- ingestion MongoDB
        db.drop_collection("recommendations")
        db.drop_collection("games")
        coll, gcoll = db["recommendations"], db["games"]
        rdocs = sub_pdf.astype({"is_recommended": bool}).to_dict("records")
        for d in rdocs:
            for k_, v in d.items():
                if hasattr(v, "item"):
                    d[k_] = v.item()
        t0 = time.perf_counter()
        for i in range(0, len(rdocs), 20000):
            coll.insert_many(rdocs[i:i + 20000], ordered=False)
        gcoll.insert_many([dict(g) for g in games_docs], ordered=False)
        mongo_insert = time.perf_counter() - t0
        del rdocs
        t0 = time.perf_counter()
        coll.create_index([("user_id", ASCENDING)])
        coll.create_index([("app_id", ASCENDING)])
        gcoll.create_index([("app_id", ASCENDING)], unique=True)
        gcoll.create_index([("tags", ASCENDING), ("positive_ratio", ASCENDING)])
        mongo_index = time.perf_counter() - t0
        cs, gs = db.command("collStats", "recommendations"), db.command("collStats", "games")
        storage = {"CSV thô (recs)": mb(dir_size(csv_path)), "Parquet Snappy (recs)": mb(dir_size(pq_path)),
                   "MongoDB data (recs)": mb(cs["storageSize"]), "MongoDB index (recs)": mb(cs["totalIndexSize"]),
                   "MongoDB tổng (recs)": mb(cs["storageSize"] + cs["totalIndexSize"])}
        ingestion = {"spark_write_parquet_s": round(spark_ingest, 2), "mongo_insert_s": round(mongo_insert, 2),
                     "mongo_index_s": round(mongo_index, 2), "rows": n, "games_docs": len(games_docs),
                     "mongo_avg_doc_bytes": cs.get("avgObjSize"), "mongo_uncompressed_mb": mb(cs["size"]),
                     "games_mongo_mb": mb(gs["storageSize"] + gs["totalIndexSize"]), "games_parquet_mb": mb(dir_size(games_pq))}
        print("[INGEST]", ingestion, storage, flush=True)

        # user có nhiều review nhất trong tập con -> point lookup có kết quả rõ ràng
        uid = int(sub_pdf.user_id.value_counts().index[0])
        uid_n = int(sub_pdf.user_id.value_counts().iloc[0])
        tag = a.tag
        queries = {}

        def sp_q1():
            return spark.read.parquet(pq_path).filter(F.col("user_id") == uid).collect()

        def mg_q1():
            return list(coll.find({"user_id": uid}, {"_id": 0}))

        def sp_q2():
            return (spark.read.parquet(games_pq).filter(F.array_contains("tags", tag) & (F.col("positive_ratio") >= 80))
                    .select("app_id", "title", "positive_ratio").collect())

        def mg_q2():
            return list(gcoll.find({"tags": tag, "positive_ratio": {"$gte": 80}}, {"_id": 0, "app_id": 1, "title": 1,
                                                                                     "positive_ratio": 1}))

        def sp_q3():
            return (spark.read.parquet(pq_path).groupBy("app_id")
                    .agg(F.count("*").alias("n"), F.avg("hours").alias("avg_hours"),
                         F.avg(F.col("is_recommended").cast("double")).alias("pos_rate"))
                    .orderBy(F.col("n").desc(), F.col("app_id")).limit(20).collect())

        def mg_q3():
            return list(coll.aggregate([
                {"$group": {"_id": "$app_id", "n": {"$sum": 1}, "avg_hours": {"$avg": "$hours"},
                            "pos_rate": {"$avg": {"$cond": ["$is_recommended", 1, 0]}}}},
                {"$sort": {"n": -1, "_id": 1}}, {"$limit": 20}], allowDiskUse=True))

        def sp_q4():
            g = spark.read.parquet(games_pq).select("app_id", "release_year")
            return (spark.read.parquet(pq_path).join(F.broadcast(g), "app_id").groupBy("release_year")
                    .agg(F.count("*").alias("n"), F.avg("hours").alias("avg_hours")).orderBy("release_year").collect())

        def mg_q4():
            return list(coll.aggregate([
                {"$group": {"_id": "$app_id", "n": {"$sum": 1}, "sum_h": {"$sum": "$hours"}}},
                {"$lookup": {"from": "games", "localField": "_id", "foreignField": "app_id", "as": "g"}},
                {"$unwind": "$g"},
                {"$group": {"_id": "$g.release_year", "n": {"$sum": "$n"}, "sum_h": {"$sum": "$sum_h"}}},
                {"$project": {"n": 1, "avg_hours": {"$divide": ["$sum_h", "$n"]}}}, {"$sort": {"_id": 1}}],
                allowDiskUse=True))

        specs = [
            ("Q1", f"Q1 Point lookup (user {uid}, {uid_n} review)", sp_q1, mg_q1,
             lambda s, m_: len(s) == len(m_)),
            ("Q2", f"Q2 Lọc tag '{tag}' & positive ≥ 80", sp_q2, mg_q2,
             lambda s, m_: sorted(r["app_id"] for r in s) == sorted(r["app_id"] for r in m_)),
            ("Q3", "Q3 Group by app_id (top 20)", sp_q3, mg_q3,
             lambda s, m_: [r["app_id"] for r in s] == [r["_id"] for r in m_]),
            ("Q4", "Q4 Join games + group by năm", sp_q4, mg_q4,
             lambda s, m_: {r["release_year"]: r["n"] for r in s} == {r["_id"]: r["n"] for r in m_}),
        ]
        for qk, label, sfn, mfn, check in specs:
            s_ms, s_runs, s_out = timeit(sfn, a.runs)
            m_ms, m_runs, m_out = timeit(mfn, a.runs)
            winner = "Spark + Parquet" if s_ms < m_ms else "MongoDB"
            queries[qk] = {"label": label, "spark_ms": s_ms, "mongo_ms": m_ms, "spark_runs_ms": s_runs,
                           "mongo_runs_ms": m_runs, "winner": winner,
                           "speedup": round(max(s_ms, m_ms) / max(min(s_ms, m_ms), 1e-6), 2),
                           "result_rows": len(s_out), "results_match": bool(check(s_out, m_out))}
            print(f"[{qk}]", queries[qk], flush=True)
        # Explain MongoDB: xác nhận dùng index
        ex = coll.find({"user_id": uid}).explain()
        queries["Q1"]["mongo_plan"] = ex["queryPlanner"]["winningPlan"].get("inputStage", ex["queryPlanner"]["winningPlan"]).get("stage")
        report["results"][key] = {"rows": n, "ingestion": ingestion, "storage_mb": storage, "queries": queries}

    # ------------------------------------------------------------------ kết luận tự động từ số liệu
    big = report["results"][list(report["results"])[-1]]["queries"]
    report["takeaways"] = [
        f"Q1 point lookup: {big['Q1']['winner']} nhanh hơn {big['Q1']['speedup']}× (MongoDB {big['Q1']['mongo_ms']} ms nhờ B-tree index "
        f"vs Spark {big['Q1']['spark_ms']} ms phải lập kế hoạch job + quét Parquet).",
        f"Q2 lọc tags (mảng bán cấu trúc): {big['Q2']['winner']} nhanh hơn {big['Q2']['speedup']}× (multikey index trên tags).",
        f"Q3 tổng hợp group-by toàn bộ: {big['Q3']['winner']} nhanh hơn {big['Q3']['speedup']}× "
        f"(Spark {big['Q3']['spark_ms']} ms vs MongoDB {big['Q3']['mongo_ms']} ms).",
        f"Q4 join + tổng hợp: {big['Q4']['winner']} nhanh hơn {big['Q4']['speedup']}× "
        f"(Spark {big['Q4']['spark_ms']} ms vs MongoDB {big['Q4']['mongo_ms']} ms).",
        "Kiến trúc lai đề xuất: HDFS + Parquet + Spark cho xử lý batch/huấn luyện/OLAP trên toàn bộ dữ liệu; "
        "MongoDB (hoặc SQLite serving) cho tra cứu theo user/game độ trễ thấp và truy vấn tài liệu bán cấu trúc phục vụ ứng dụng.",
    ]
    write_json(os.path.join(docs, "metrics_benchmark_nosql.json"), report)
    make_chart(report, os.path.join(docs, "figures", "benchmark_spark_vs_mongodb.png"))
    spark.stop()
    client.close()


def make_chart(report, out):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    plt.rcParams["font.family"] = "DejaVu Sans"
    keys = list(report["results"])
    fig, axes = plt.subplots(1, len(keys) + 1, figsize=(6 * (len(keys) + 1), 5.2), dpi=170)
    for ax, k in zip(axes, keys):
        qs = report["results"][k]["queries"]
        names = list(qs)
        x = range(len(names))
        s = [qs[n]["spark_ms"] for n in names]
        m_ = [qs[n]["mongo_ms"] for n in names]
        b1 = ax.bar([i - 0.2 for i in x], s, 0.4, label="Spark + Parquet", color="#044F9E")
        b2 = ax.bar([i + 0.2 for i in x], m_, 0.4, label="MongoDB", color="#27AE60")
        ax.set_yscale("log")
        ax.set_xticks(list(x))
        ax.set_xticklabels(["Q1\nPoint lookup", "Q2\nLọc tags", "Q3\nGroup by", "Q4\nJoin + agg"])
        ax.set_ylabel("Độ trễ trung bình (ms, thang log)")
        ax.set_title(f"Độ trễ truy vấn – {k} dòng", color="#044F9E", fontweight="bold")
        for bars in (b1, b2):
            for bar in bars:
                ax.annotate(f"{bar.get_height():.0f}", (bar.get_x() + bar.get_width() / 2, bar.get_height()),
                            ha="center", va="bottom", fontsize=8)
        ax.legend()
        ax.grid(axis="y", alpha=.3)
    ax = axes[-1]
    st = report["results"][keys[-1]]["storage_mb"]
    labels = ["CSV thô (recs)", "Parquet Snappy (recs)", "MongoDB data (recs)", "MongoDB index (recs)"]
    vals = [st[l_] for l_ in labels]
    bars = ax.bar(["CSV thô", "Parquet\nSnappy", "MongoDB\ndata", "MongoDB\nindex"], vals,
                  color=["#999999", "#044F9E", "#27AE60", "#82E0AA"])
    for bar in bars:
        ax.annotate(f"{bar.get_height():.1f} MB", (bar.get_x() + bar.get_width() / 2, bar.get_height()),
                    ha="center", va="bottom", fontsize=9)
    ax.set_title(f"Dung lượng lưu trữ – {keys[-1]} dòng", color="#044F9E", fontweight="bold")
    ax.set_ylabel("MB")
    ax.grid(axis="y", alpha=.3)
    fig.suptitle("Apache Spark + Parquet vs MongoDB trên dữ liệu Steam thật", fontsize=14, fontweight="bold")
    fig.tight_layout()
    fig.savefig(out, dpi=170)
    print(f"[OK] Đã lưu {out}")


if __name__ == "__main__":
    main()
