"""T2 — Tạo bộ dữ liệu mẫu ~10.000 dòng (data/sample/) từ dữ liệu Kaggle thật.

Cách lấy mẫu (có tính lặp lại, seed cố định):
  1. Lấy 2.000 game có nhiều review nhất (đảm bảo ma trận user x game đủ dày để ALS học được).
  2. Chọn ngẫu nhiên người chơi có >= 5 review trong nhóm game đó, lấy toàn bộ review của họ
     cho tới khi đủ 10.000 dòng recommendations.
  3. games.csv / games_metadata.json = các game xuất hiện trong mẫu + bổ sung game ngẫu nhiên
     cho đủ 10.000 dòng; users.csv = các user xuất hiện trong mẫu (bản ghi users gốc).
Dùng DuckDB để cắt mẫu nhanh, không cần Spark.
"""
import argparse
import os

import duckdb


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--raw", default="data/raw")
    p.add_argument("--out", default="data/sample")
    p.add_argument("--rows", type=int, default=10000)
    a = p.parse_args()
    os.makedirs(a.out, exist_ok=True)
    c = duckdb.connect()
    c.execute("SELECT setseed(0.42)")
    raw = a.raw
    c.execute(f"CREATE TABLE r AS SELECT * FROM read_csv('{raw}/recommendations.csv', header=true, all_varchar=true)")
    c.execute("CREATE TABLE topg AS SELECT app_id FROM r GROUP BY app_id ORDER BY count(*) DESC LIMIT 2000")
    c.execute("CREATE TABLE rt AS SELECT r.* FROM r JOIN topg USING(app_id)")
    c.execute("CREATE TABLE u5 AS SELECT user_id, count(*) n, hash(user_id || 'steam42') h FROM rt GROUP BY user_id HAVING count(*) >= 5")
    c.execute(f"""CREATE TABLE pick AS SELECT user_id FROM (
                  SELECT user_id, sum(n) OVER (ORDER BY h) cum FROM u5) WHERE cum <= {a.rows}""")
    c.execute("""CREATE TABLE rs AS SELECT rt.app_id, rt.helpful, rt.funny, rt.date, rt.is_recommended, rt.hours, rt.user_id, rt.review_id
                 FROM rt JOIN pick USING(user_id) ORDER BY CAST(rt.review_id AS BIGINT)""")
    c.execute(f"COPY rs TO '{a.out}/recommendations.csv' (HEADER, DELIMITER ',', QUOTE '')")
    n_rs = c.execute("SELECT count(*), count(DISTINCT user_id), count(DISTINCT app_id) FROM rs").fetchone()

    c.execute(f"CREATE TABLE g AS SELECT * FROM read_csv('{raw}/games.csv', header=true, all_varchar=true)")
    c.execute(f"""CREATE TABLE gs AS
        SELECT * FROM g WHERE app_id IN (SELECT app_id FROM rs)
        UNION ALL
        (SELECT * FROM g WHERE app_id NOT IN (SELECT app_id FROM rs) ORDER BY hash(app_id || 'g42')
         LIMIT {a.rows} - (SELECT count(DISTINCT app_id) FROM rs))""")
    c.execute(f"COPY (SELECT * FROM gs ORDER BY CAST(app_id AS BIGINT)) TO '{a.out}/games.csv' (HEADER, DELIMITER ',')")

    c.execute(f"CREATE TABLE u AS SELECT * FROM read_csv('{raw}/users.csv', header=true, all_varchar=true)")
    c.execute(f"COPY (SELECT * FROM u WHERE user_id IN (SELECT user_id FROM rs)) TO '{a.out}/users.csv' (HEADER, DELIMITER ',')")

    keep = {int(x[0]) for x in c.execute("SELECT app_id FROM gs").fetchall()}
    import json
    n_meta = 0
    with open(f"{raw}/games_metadata.json", encoding="utf-8") as fi, open(f"{a.out}/games_metadata.json", "w", encoding="utf-8") as fo:
        for line in fi:
            if line.strip() and json.loads(line)["app_id"] in keep:
                fo.write(line)
                n_meta += 1
    n_g = c.execute("SELECT count(*) FROM gs").fetchone()[0]
    n_u = c.execute("SELECT count(*) FROM u WHERE user_id IN (SELECT user_id FROM rs)").fetchone()[0]
    print(f"recommendations={n_rs[0]} (users={n_rs[1]}, apps={n_rs[2]}), games={n_g}, users={n_u}, games_metadata={n_meta}")


if __name__ == "__main__":
    main()
