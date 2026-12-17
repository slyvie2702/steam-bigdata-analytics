"""Tiện ích dùng chung cho mọi job PySpark của đồ án Steam Big Data.

- Tạo SparkSession thống nhất (chạy local hoặc trên cụm Docker Spark).
- Ghép đường dẫn cho cả 2 chế độ: hệ thống file cục bộ (data/raw ...) và HDFS
  (hdfs://namenode:9000/steam/raw ...).
- Đo dung lượng thư mục/tệp qua Hadoop FileSystem API (dùng được cho cả local và HDFS).
- Ghi metrics ra JSON + bộ đếm thời gian từng bước (stage timer).
"""
import argparse
import json
import os
import time
from contextlib import contextmanager

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def jpath(base, *parts):
    """Ghép đường dẫn cho cả local path và URI hdfs:// (không dùng os.path cho URI)."""
    base = base.rstrip("/")
    return "/".join([base] + [p.strip("/") for p in parts])


def is_remote(path):
    return "://" in path and not path.startswith("file://")


def abs_local(path):
    """Đổi đường dẫn tương đối (data/raw) thành tuyệt đối theo thư mục gốc repo."""
    if is_remote(path) or os.path.isabs(path):
        return path
    return os.path.join(ROOT, path)


def base_parser(description, input_default, output_default):
    p = argparse.ArgumentParser(description=description)
    p.add_argument("--input-base", default=input_default,
                   help="Thư mục/URI đầu vào, vd data/raw hoặc hdfs://namenode:9000/steam/raw")
    p.add_argument("--output-base", default=output_default,
                   help="Thư mục/URI đầu ra, vd data/processed hoặc hdfs://namenode:9000/steam/processed")
    p.add_argument("--docs-dir", default="docs", help="Nơi ghi metrics JSON (luôn là thư mục cục bộ)")
    p.add_argument("--master", default=os.environ.get("SPARK_MASTER"),
                   help="Spark master, vd local[*] hoặc spark://spark-master:7077. Bỏ trống: dùng master của "
                        "spark-submit, hoặc local[*] khi chạy bằng python")
    p.add_argument("--driver-memory", default=os.environ.get("SPARK_DRIVER_MEMORY", "8g"))
    p.add_argument("--shuffle-partitions", type=int, default=int(os.environ.get("SPARK_SHUFFLE_PARTITIONS", "64")))
    p.add_argument("--sample", action="store_true", help="Chạy trên bộ mẫu (metrics ghi vào docs/sample_run/)")
    return p


def resolve_args(args):
    args.input_base = abs_local(args.input_base)
    args.output_base = abs_local(args.output_base)
    args.docs_dir = abs_local(args.docs_dir)
    if args.sample:
        args.docs_dir = os.path.join(args.docs_dir, "sample_run")
    os.makedirs(args.docs_dir, exist_ok=True)
    return args


def get_spark(app_name, master=None, driver_memory="8g", shuffle_partitions=64, extra=None):
    from pyspark.sql import SparkSession

    b = SparkSession.builder.appName(app_name)
    if master:
        b = b.master(master)
    elif "PYSPARK_GATEWAY_PORT" not in os.environ and "SPARK_SUBMIT_OPTS" not in os.environ \
            and not os.environ.get("PYSPARK_SUBMIT_ARGS"):
        b = b.master("local[*]")   # chạy trực tiếp bằng python -> chế độ local, dùng mọi lõi CPU
    b = (b.config("spark.driver.memory", driver_memory)
         .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
         .config("spark.sql.adaptive.enabled", "true")
         .config("spark.sql.parquet.compression.codec", "snappy")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.driver.maxResultSize", "2g")
         # StringIndexer trên ~14 triệu user_id cần buffer Kryo lớn khi broadcast bảng nhãn
         .config("spark.kryoserializer.buffer.max", "1g"))
    for k, v in (extra or {}).items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def path_size_bytes(spark, path):
    """Tổng dung lượng (bytes) của tệp/thư mục qua Hadoop FileSystem (local hoặc HDFS)."""
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(conf)
    if not fs.exists(p):
        return 0
    return int(fs.getContentSummary(p).getLength())


def mb(n_bytes):
    return round(n_bytes / 1024 / 1024, 2)


class StageTimer:
    """Đo thời gian từng bước, lưu vào dict để ghi ra metrics JSON."""

    def __init__(self):
        self.stages = {}

    @contextmanager
    def stage(self, name):
        t0 = time.time()
        print(f"[STAGE] >>> {name} ...", flush=True)
        yield
        dt = round(time.time() - t0, 2)
        self.stages[name] = dt
        print(f"[STAGE] <<< {name}: {dt}s", flush=True)


def write_json(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2, default=str)
    print(f"[OK] Đã ghi {path}")


def read_json(path, default=None):
    if not os.path.exists(path):
        return default
    with open(path, encoding="utf-8") as f:
        return json.load(f)
