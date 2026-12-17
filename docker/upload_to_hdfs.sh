#!/bin/bash
# Đẩy dữ liệu Steam lên HDFS theo cấu trúc 3 tầng /steam/raw, /steam/processed, /steam/output.
# Chạy từ máy host:   docker exec namenode bash /upload_to_hdfs.sh          (dữ liệu đầy đủ data/raw)
#                     docker exec namenode bash /upload_to_hdfs.sh sample   (bộ mẫu data/sample)
set -e
SRC=/data/raw
DST=/steam/raw
if [ "$1" = "sample" ]; then SRC=/data/sample; DST=/steam_sample/raw; fi
BASE=$(dirname "$DST")
hdfs dfs -mkdir -p "$DST" "$BASE/processed" "$BASE/output"
for f in games.csv users.csv recommendations.csv games_metadata.json; do
  if [ ! -f "$SRC/$f" ]; then echo "Thiếu $SRC/$f" >&2; exit 1; fi
  echo "-> put $SRC/$f  $DST/$f"
  hdfs dfs -put -f "$SRC/$f" "$DST/$f"
done
echo "== Nội dung $DST =="
hdfs dfs -ls -h "$DST"
hdfs dfs -du -s -h "$DST"
echo "== Thông tin block của recommendations.csv =="
hdfs fsck "$DST/recommendations.csv" -files -blocks | tail -n 12
