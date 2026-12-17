"""Kiểm thử khói (smoke test) cho serving DB + Dashboard Streamlit + metrics JSON.

  python tests/smoke_test.py --db data/serving/steam_serving.db --docs-dir docs
Kiểm tra: tính toàn vẹn SQLite, số dòng bảng, mọi truy vấn dashboard dùng, hàm cold-start,
chạy app bằng streamlit.testing (mọi tab) và phát hiện exception runtime.
"""
import argparse
import json
import math
import os
import sqlite3
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

EXPECTED_TABLES = ["games", "game_tags", "top_n", "user_clusters", "user_history", "serving_users", "fallback_by_tag",
                   "cluster_top_games", "cluster_top_tags", "kmeans_sweep", "cluster_profile", "als_experiments", "meta",
                   "ms_kpi_summary", "ms_games_by_year", "ms_reviews_by_year", "ms_top_tags", "ms_top_tags_by_reviews",
                   "ms_price_distribution", "ms_rating_distribution", "ms_hours_hist_raw", "ms_hours_hist_log1p",
                   "ms_hours_quantiles", "ms_recommendation_ratio", "ms_most_reviewed_games", "ms_top_rated_games",
                   "ms_user_activity_dist"]


def check(cond, msg, failures):
    print(("  [PASS] " if cond else "  [FAIL] ") + msg)
    if not cond:
        failures.append(msg)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--db", default="data/serving/steam_serving.db")
    p.add_argument("--docs-dir", default="docs")
    a = p.parse_args()
    db = a.db if os.path.isabs(a.db) else os.path.join(ROOT, a.db)
    docs = a.docs_dir if os.path.isabs(a.docs_dir) else os.path.join(ROOT, a.docs_dir)
    failures = []
    report = {"db": db}

    print("1) Tính toàn vẹn SQLite")
    con = sqlite3.connect(db)
    check(con.execute("PRAGMA integrity_check").fetchone()[0] == "ok", "PRAGMA integrity_check = ok", failures)
    tables = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    for t in EXPECTED_TABLES:
        check(t in tables, f"có bảng {t}", failures)
    counts = {}
    for t in sorted(tables):
        counts[t] = con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
        check(counts[t] > 0, f"{t}: {counts[t]} dòng > 0", failures)
    report["table_counts"] = counts
    # Kiểm tra giá trị null ở các cột quan trọng
    for t, cols in [("games", ["app_id"]), ("top_n", ["user_id", "rank", "app_id", "predicted_score", "source"]),
                    ("user_clusters", ["user_id", "cluster_id", "cluster_name"]), ("user_history", ["user_id", "app_id"])]:
        for c in cols:
            n = con.execute(f"SELECT COUNT(*) FROM {t} WHERE {c} IS NULL").fetchone()[0]
            check(n == 0, f"{t}.{c} không có NULL ({n})", failures)
    n_titles = con.execute("SELECT COUNT(*) FROM top_n t LEFT JOIN games g USING(app_id) WHERE g.title IS NULL").fetchone()[0]
    check(n_titles == 0, f"mọi game gợi ý đều có tên trong bảng games ({n_titles} thiếu)", failures)
    bad_rank = con.execute("SELECT COUNT(*) FROM (SELECT user_id, COUNT(*) c, MAX(rank) m FROM top_n GROUP BY user_id) "
                           "WHERE c > 10 OR m > 10").fetchone()[0]
    check(bad_rank == 0, f"mỗi user có tối đa 10 gợi ý ({bad_rank} vi phạm)", failures)
    dup = con.execute("SELECT COUNT(*) FROM (SELECT user_id, app_id, COUNT(*) c FROM top_n GROUP BY 1,2 HAVING c > 1)").fetchone()[0]
    check(dup == 0, f"không có game trùng trong danh sách gợi ý của 1 user ({dup})", failures)
    leak = con.execute("SELECT COUNT(*) FROM top_n t JOIN user_history h ON t.user_id=h.user_id AND t.app_id=h.app_id").fetchone()[0]
    check(leak == 0, f"game đã chơi không xuất hiện lại trong gợi ý ({leak})", failures)
    srcs = dict(con.execute("SELECT source, COUNT(*) FROM top_n GROUP BY source").fetchall())
    check(set(srcs) <= {"ALS", "Fallback_Tags"} and len(srcs) >= 1, f"source hợp lệ: {srcs}", failures)
    report["top_n_by_source"] = srcs
    uc_missing = con.execute("SELECT COUNT(*) FROM serving_users s LEFT JOIN user_clusters u USING(user_id) "
                             "WHERE u.user_id IS NULL").fetchone()[0]
    check(uc_missing == 0, f"mọi user phục vụ đều có nhãn cụm K-Means ({uc_missing} thiếu)", failures)

    print("2) Metrics JSON")
    for f in ["metrics_preprocess.json", "metrics_eda.json", "metrics_als.json", "metrics_kmeans.json", "metrics_serving.json"]:
        fp = os.path.join(docs, f)
        ok = os.path.exists(fp)
        if ok:
            try:
                json.load(open(fp, encoding="utf-8"))
            except Exception as e:  # noqa
                ok = False
        check(ok, f"{f} tồn tại & JSON hợp lệ", failures)

    print("3) Dashboard Streamlit (streamlit.testing)")
    os.environ["STEAM_DB"] = db
    from streamlit.testing.v1 import AppTest
    at = AppTest.from_file(os.path.join(ROOT, "src/dashboard/app.py"), default_timeout=120)
    at.run()
    check(len(at.exception) == 0, f"chạy mặc định không exception ({[e.value for e in at.exception]})", failures)
    # Mode B cold-start theo tags
    try:
        at.radio[0].set_value(at.radio[0].options[1]).run()
        check(len(at.exception) == 0, f"Chế độ B (Cold-start) không exception ({[e.value for e in at.exception]})", failures)
        check(len(at.dataframe) >= 1, "Chế độ B hiển thị bảng gợi ý", failures)
        at.multiselect[0].set_value(["RPG", "Horror"]).run()
        check(len(at.exception) == 0, f"Cold-start với tags [RPG, Horror] không exception", failures)
    except Exception as e:  # noqa
        check(False, f"Chế độ B lỗi: {e}", failures)
    at2 = AppTest.from_file(os.path.join(ROOT, "src/dashboard/app.py"), default_timeout=120)
    at2.run()
    try:
        cold_uid = con.execute("SELECT user_id FROM serving_users WHERE main_source='Fallback_Tags' LIMIT 1").fetchone()
        uid = con.execute("SELECT user_id FROM serving_users WHERE main_source='ALS' LIMIT 1").fetchone()[0]
        at2.text_input[0].set_value(str(uid)).run()
        check(len(at2.exception) == 0, f"Mode A nhập User ID {uid} (ALS) không exception ({[e.value for e in at2.exception]})",
              failures)
        check(len(at2.dataframe) >= 2, f"Mode A hiển thị lịch sử + gợi ý cho user {uid}", failures)
        at2.text_input[0].set_value("999999999999").run()
        check(len(at2.exception) == 0, "Mode A với User ID không tồn tại -> chuyển Cold-start, không exception", failures)
        at2.text_input[0].set_value("abc").run()
        check(len(at2.exception) == 0, "Mode A với User ID không phải số -> báo lỗi thân thiện, không exception", failures)
        if cold_uid:
            at2.text_input[0].set_value(str(cold_uid[0])).run()
            check(len(at2.exception) == 0, f"Mode A user cold-start {cold_uid[0]} không exception", failures)
        tag = con.execute("SELECT tag FROM ms_top_tags_by_reviews LIMIT 1").fetchone()[0]
        at2.text_input[0].set_value(str(uid)).run()
        if at2.multiselect:
            at2.multiselect[-1].set_value([tag]).run()
            check(len(at2.exception) == 0, f"Mode A lọc theo thể loại '{tag}' không exception", failures)
        if len(at2.selectbox) > 0:
            pass
    except Exception as e:  # noqa
        check(False, f"Mode A lỗi: {e}", failures)
    # Tab 2: chọn từng cụm
    try:
        at3 = AppTest.from_file(os.path.join(ROOT, "src/dashboard/app.py"), default_timeout=120)
        at3.run()
        names = [r[0] for r in con.execute("SELECT cluster_name_vi FROM cluster_profile")]
        for nm in names:
            at3.selectbox[0].set_value(nm).run()
            check(len(at3.exception) == 0, f"Tab 2 chọn cụm '{nm}' không exception", failures)
    except Exception as e:  # noqa
        check(False, f"Tab 2 lỗi: {e}", failures)

    print("4) Hàm cold-start trả về kết quả hợp lý")
    import importlib.util
    con2 = sqlite3.connect(db)
    rows = con2.execute("SELECT g.title, g.tags FROM fallback_by_tag f JOIN games g USING(app_id) WHERE f.tag='Horror' "
                        "ORDER BY f.rank LIMIT 5").fetchall()
    check(len(rows) > 0, f"fallback_by_tag có game cho tag Horror: {[r[0] for r in rows]}", failures)

    report["failures"] = failures
    report["passed"] = not failures
    os.makedirs(docs, exist_ok=True)
    with open(os.path.join(docs, "smoke_test_report.json"), "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    print(f"\nKẾT QUẢ: {'PASS' if not failures else 'FAIL'} ({len(failures)} lỗi)")
    sys.exit(0 if not failures else 1)


if __name__ == "__main__":
    main()
