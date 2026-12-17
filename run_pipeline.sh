#!/usr/bin/env bash
# Chạy toàn bộ pipeline đồ án Steam Big Data (Linux/macOS/WSL).
#   ./run_pipeline.sh            -> dữ liệu Kaggle đầy đủ (data/raw) ở chế độ Spark local
#   ./run_pipeline.sh --sample   -> bộ mẫu 10k dòng (data/sample), chạy trong vài phút
#   ./run_pipeline.sh --docker   -> spark-submit vào cụm Docker (HDFS + Spark), dữ liệu trên hdfs://namenode:9000/steam
#   Thêm --with-benchmark để chạy benchmark Spark/Parquet vs MongoDB (cần MONGOD_BIN hoặc container mongodb).
# Biến môi trường: PYTHON (mặc định python3), SPARK_DRIVER_MEMORY (mặc định 8g), MONGOD_BIN.
set -euo pipefail
cd "$(dirname "$0")"
PY=${PYTHON:-python3}
MODE=local; BENCH=0
for a in "$@"; do
  case "$a" in
    --sample) MODE=sample ;;
    --docker) MODE=docker ;;
    --with-benchmark) BENCH=1 ;;
    *) echo "Tham số không hợp lệ: $a"; exit 2 ;;
  esac
done
export PYTHONIOENCODING=utf-8
mkdir -p logs

step() {  # step <tên> <lệnh...>
  local name=$1; shift
  echo "================ [$name] $(date '+%H:%M:%S') ================"
  local t0
  t0=$(date +%s)
  set +e
  "$@" > "logs/${MODE}_${name}.log" 2>&1
  local rc=$?
  set -e
  grep -E "^\[|OK|Error|Traceback" "logs/${MODE}_${name}.log" | grep -v WARN || true
  if [ "$rc" -ne 0 ]; then echo "!! Bước $name lỗi (exit $rc). Xem logs/${MODE}_${name}.log"; exit "$rc"; fi
  echo "   -> $name xong sau $(( $(date +%s) - t0 )) s"
}

if [ "$MODE" = "sample" ]; then
  RAW=data/sample; PROC=data/sample_run/processed; OUT=data/sample_run/output; SERV=data/sample_run/serving
  COMMON=(--sample --driver-memory 2g --shuffle-partitions 8)
  ALS_ARGS=(--min-user-reviews 3 --min-game-reviews 3 --eval-users 500 --topn-active-users 300 --topn-random-users 200 --cold-users 100 --candidates 100 --max-iter 5 --grid 10:0.1:1,20:0.1:10)
  run() { "$PY" "$@"; }
elif [ "$MODE" = "local" ]; then
  RAW=data/raw; PROC=data/processed; OUT=data/output; SERV=data/serving
  COMMON=(--driver-memory "${SPARK_DRIVER_MEMORY:-8g}")
  ALS_ARGS=()
  run() { "$PY" "$@"; }
else
  RAW=hdfs://namenode:9000/steam/raw; PROC=hdfs://namenode:9000/steam/processed; OUT=hdfs://namenode:9000/steam/output
  SERV=/opt/project/data/serving
  COMMON=(--docs-dir /opt/project/docs/docker_run)
  ALS_ARGS=()
  run() { docker exec -w /opt/project spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
            --driver-memory "${SPARK_DRIVER_MEMORY:-4g}" --executor-memory "${SPARK_EXECUTOR_MEMORY:-4g}" "/opt/project/$1" "${@:2}"; }
fi

step 1_preprocess run src/preprocess/preprocess.py --input-base "$RAW" --output-base "$PROC" "${COMMON[@]}"
if [ -f data/external/steamspy_tags_missing.json ]; then
  step 1b_enrich_tags run src/preprocess/enrich_tags.py --input-base "$PROC" --output-base "$PROC" "${COMMON[@]}"
else
  echo "(Bỏ qua bổ sung tags: chưa có data/external/steamspy_tags_missing.json — chạy src/tools/fetch_steamspy_tags.py)"
fi
step 2_eda        run src/preprocess/eda.py --input-base "$PROC" --output-base "$OUT" "${COMMON[@]}"
step 3_kmeans     run src/models/kmeans/train_kmeans.py --input-base "$PROC" --output-base "$OUT" "${COMMON[@]}"
step 4_als        run src/models/als/train_als.py --input-base "$PROC" --output-base "$OUT" "${COMMON[@]}" ${ALS_ARGS[@]+"${ALS_ARGS[@]}"}
step 5_serving    run src/dashboard/export_serving.py --input-base "$PROC" --model-base "$OUT" --output-base "$SERV" "${COMMON[@]}"
if [ "$MODE" = "sample" ]; then
  step 6_figures "$PY" src/report/make_figures.py --docs-dir docs/sample_run
  if [ "$BENCH" = 1 ]; then
    step 7_benchmark "$PY" src/benchmark/benchmark_spark_vs_mongo.py --processed "$PROC" --work-dir data/sample_run/benchmark \
      --sizes 2000,5000 --docs-dir docs/sample_run --driver-memory 1g ${MONGOD_BIN:+--mongod-bin "$MONGOD_BIN" --mongo-dbpath /tmp/steam_mongo_sample --mongo-uri mongodb://127.0.0.1:27027}
  fi
elif [ "$MODE" = "local" ]; then
  step 6_figures "$PY" src/report/make_figures.py --docs-dir docs
  if [ "$BENCH" = 1 ]; then
    step 7_benchmark "$PY" src/benchmark/benchmark_spark_vs_mongo.py --processed "$PROC" --sizes 500000,2000000 \
      ${MONGOD_BIN:+--mongod-bin "$MONGOD_BIN" --mongo-dbpath /tmp/steam_mongo_data --mongo-uri mongodb://127.0.0.1:27027}
  fi
fi
echo "Hoàn tất. Mở dashboard:  STEAM_DB=$SERV/steam_serving.db streamlit run src/dashboard/app.py"
