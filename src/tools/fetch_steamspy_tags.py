"""Bổ sung tags còn thiếu trong games_metadata.json của bộ Kaggle (phát hiện khi kiểm tra chất lượng).

Phát hiện: 1.244/50.872 game trong games_metadata.json có "tags": [] — trong đó có hầu hết game lớn nhất
(Team Fortress 2, Rust, CS:GO, Dota 2, Cyberpunk 2077, The Witcher 3 ...) chiếm ~50,8% tổng số review.
=> Biểu đồ thể loại EDA, fallback cold-start theo tags và kiểm tra định tính gợi ý bị lệch nếu bỏ qua.

Cách xử lý: lấy tags cộng đồng Steam (kèm số phiếu, sắp xếp giảm dần) từ API công khai SteamSpy
(https://steamspy.com/api.php?request=appdetails&appid=...) cho đúng các app_id bị thiếu, lưu vào
data/external/steamspy_tags_missing.json. Sau đó chạy src/preprocess/enrich_tags.py để ghép vào games_enriched.
"""
import argparse
import json
import os
import time
import urllib.request


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--metadata", default="data/raw/games_metadata.json")
    p.add_argument("--out", default="data/external/steamspy_tags_missing.json")
    p.add_argument("--delay", type=float, default=1.05, help="SteamSpy giới hạn 1 request/giây cho appdetails")
    a = p.parse_args()
    missing = []
    with open(a.metadata, encoding="utf-8") as f:
        for line in f:
            if line.strip():
                d = json.loads(line)
                if not d.get("tags"):
                    missing.append(int(d["app_id"]))
    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    cache = {}
    if os.path.exists(a.out):
        cache = json.load(open(a.out, encoding="utf-8"))
    todo = [m for m in missing if str(m) not in cache]
    print(f"Thiếu tags: {len(missing)} game; đã có cache: {len(missing) - len(todo)}; cần tải: {len(todo)}", flush=True)
    for i, app in enumerate(todo, 1):
        for attempt in range(4):
            try:
                req = urllib.request.Request(f"https://steamspy.com/api.php?request=appdetails&appid={app}",
                                             headers={"User-Agent": "Mozilla/5.0 (HUIT big data course project)"})
                d = json.load(urllib.request.urlopen(req, timeout=30))
                tags = d.get("tags")
                if isinstance(tags, dict):
                    cache[str(app)] = [t for t, _ in sorted(tags.items(), key=lambda kv: -kv[1])]
                else:
                    cache[str(app)] = []
                break
            except Exception as e:  # noqa
                print(f"  lỗi {app}: {e}; thử lại", flush=True)
                time.sleep(5 * (attempt + 1))
        if i % 50 == 0:
            json.dump(cache, open(a.out, "w", encoding="utf-8"), ensure_ascii=False)
            print(f"  {i}/{len(todo)}", flush=True)
        time.sleep(a.delay)
    json.dump(cache, open(a.out, "w", encoding="utf-8"), ensure_ascii=False)
    got = sum(1 for m in missing if cache.get(str(m)))
    print(f"[OK] {a.out}: {got}/{len(missing)} game được bổ sung tags")


if __name__ == "__main__":
    main()
