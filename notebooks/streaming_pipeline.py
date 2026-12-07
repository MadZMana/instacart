"""Replay Instacart into Spark Structured Streaming and score customers with GBT."""

import argparse
import csv
import json
import tempfile
import threading
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from itertools import islice
from pathlib import Path
from uuid import uuid4

from pyspark import StorageLevel
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

from customer_return_features import (
    ANCHOR_ORDER, FEATURE_COLUMNS, MODEL_PATH, ORDER_SCHEMA, REPLAY_COLUMNS,
    enrich_first_orders, features_from_orders,
)


HDFS = "hdfs://namenode:9000/instacart"
OUTPUT = Path("/home/kuro/work/output/streaming")
DATASET_ORDERS = 3_421_083
EVENT_SCHEMA = (
    "order_id INT, user_id INT, order_number INT, order_dow INT, order_hour_of_day INT, "
    "days_since_prior_order DOUBLE, basket_size LONG, reordered_items LONG, "
    "cycle LONG, cycle_time TIMESTAMP, file_seq LONG"
)


class DashboardMetrics:
    def __init__(self, file, run_id, args):
        self.file = file
        self.lock = threading.Lock()
        self.history = deque(maxlen=120)
        self.published = {}
        self.updates = {}
        self.last_batch = -1
        self.state = {
            "run_id": run_id, "status": "preparing", "dataset_orders": DATASET_ORDERS,
            "orders_per_cycle": args.orders, "orders_per_file": args.batch_size,
            "interval_s": args.interval, "cycles_requested": args.cycles,
            "sent": 0, "processed": 0, "invalid": 0, "duplicates": 0, "late": 0,
            "scored": 0, "customers_seen": 0, "scored_cycle": 0,
            "cycle": 0, "files_sent": 0, "files_processed": 0,
            "latest_predictions": [], "recent_batches": [],
        }
        self.file.parent.mkdir(parents=True, exist_ok=False)
        self._write()

    def _write(self):
        self.state["updated_at"] = datetime.now(timezone.utc).isoformat()
        self.state["backlog"] = max(0, self.state["sent"] - self.state["processed"])
        self.state["recent_batches"] = list(self.history)
        temporary = self.file.with_suffix(".tmp")
        temporary.write_text(json.dumps(self.state, ensure_ascii=False, allow_nan=False))
        temporary.replace(self.file)

    def status(self, status, message=None):
        with self.lock:
            self.state.update(status=status, message=message)
            self._write()

    def publish(self, cycle, sequence, count, published_at, input_rate):
        with self.lock:
            self.published[sequence] = (cycle, published_at, input_rate)
            self.state["cycle"] = cycle
            self.state["sent"] += count
            self.state["files_sent"] += 1
            self.state["input_rate"] = input_rate
            self._write()

    def record_update(self, batch_id, summary, examples):
        with self.lock:
            if any(summary.values()):
                self.updates[batch_id] = summary, examples

    def progress(self, progress):
        batch_id = progress["batchId"]
        with self.lock:
            if not progress["numInputRows"] or batch_id <= self.last_batch:
                return
            self.last_batch = batch_id
            summary, examples = self.updates.pop(batch_id, ({}, []))
            quality = progress["observedMetrics"]["quality"]
            rows = int(quality["received"])
            invalid = int(quality["invalid"])
            late = sum(s["numRowsDroppedByWatermark"] for s in progress["stateOperators"])
            duplicates = max(0, rows - invalid - late - summary.get("new_orders", 0))
            sequence = quality["file_seq"]
            cycle, sent_at, input_rate = self.published.pop(sequence, (None, None, None))
            latency_s = round(time.monotonic() - sent_at, 3) if sent_at is not None else None
            scored = summary.get("scored", 0)
            self.state["processed"] += rows
            self.state["invalid"] += invalid
            self.state["duplicates"] += duplicates
            self.state["late"] += late
            self.state["scored"] += scored
            self.state["customers_seen"] += summary.get("new_customers", 0)
            self.state["files_processed"] += 1
            if examples:
                self.state["latest_predictions"] = examples
                self.state["scored_cycle"] = examples[0]["cycle"]
            self.history.append({
                "batch_id": batch_id, "cycle": cycle, "rows": rows, "scored": scored,
                "processed_total": self.state["processed"], "scored_total": self.state["scored"],
                "input_rate": input_rate, "processing_rate": round(progress["processedRowsPerSecond"], 2),
                "batch_s": round(progress["durationMs"]["triggerExecution"] / 1000, 3),
                "latency_s": latency_s,
            })
            self._write()


def prepare_replay(spark, hdfs_fs, hdfs_path, run_root, local_file, order_limit):
    orders = spark.read.schema(ORDER_SCHEMA).option("header", True).csv(f"{HDFS}/raw/orders.csv")
    customers = (
        orders.filter(F.col("order_number") == ANCHOR_ORDER)
        .select("user_id").orderBy("user_id").limit((order_limit + ANCHOR_ORDER - 1) // ANCHOR_ORDER)
    )
    enriched = enrich_first_orders(spark, HDFS, orders.join(customers, "user_id"))
    directory = hdfs_path(f"{run_root}/prepared")
    (
        enriched.orderBy("order_number", "user_id").limit(order_limit)
        .coalesce(1).sortWithinPartitions("order_number", "user_id")
        .write.option("header", True).csv(directory.toString())
    )
    [part] = [
        status.getPath() for status in hdfs_fs.listStatus(directory)
        if status.getPath().getName().endswith(".csv")
    ]
    hdfs_fs.copyToLocalFile(False, part, hdfs_path(local_file.as_uri()), True)


def replay(args, source, hdfs_fs, hdfs_path, run_root, metrics, stop):
    cycle_clock = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    cycle = 0
    sequence = 0
    previous_sent = None
    local_batch = source.with_name("batch.csv")
    while not stop.is_set() and (not args.cycles or cycle < args.cycles):
        cycle += 1
        cycle_time = (cycle_clock + timedelta(hours=cycle - 1)).strftime("%Y-%m-%d %H:%M:%S")
        cycle_rows = 0
        with source.open(newline="") as stream:
            input_rows = csv.reader(stream)
            if next(input_rows) != REPLAY_COLUMNS:
                raise RuntimeError("Kolom file replay berbeda dari skema model.")
            while not stop.is_set() and (rows := list(islice(input_rows, args.batch_size))):
                sequence += 1
                name = f"events_{sequence:012d}.csv"
                with local_batch.open("w", newline="") as staged_file:
                    writer = csv.writer(staged_file)
                    writer.writerow([*REPLAY_COLUMNS, "cycle", "cycle_time", "file_seq"])
                    writer.writerows([*row, cycle, cycle_time, sequence] for row in rows)
                staged = hdfs_path(f"{run_root}/staging/{name}")
                final = hdfs_path(f"{run_root}/inbox/{name}")
                hdfs_fs.copyFromLocalFile(False, False, hdfs_path(local_batch.as_uri()), staged)
                if not hdfs_fs.rename(staged, final):
                    raise RuntimeError(f"Gagal mempublikasikan {name} ke HDFS.")
                sent_at = time.monotonic()
                input_rate = round(len(rows) / (sent_at - previous_sent), 2) if previous_sent else None
                previous_sent = sent_at
                cycle_rows += len(rows)
                metrics.publish(cycle, sequence, len(rows), sent_at, input_rate)
                if cycle_rows == args.orders and cycle == args.cycles:
                    break
                stop.wait(args.interval)
        if not stop.is_set() and cycle_rows != args.orders:
            raise RuntimeError(f"Replay memuat {cycle_rows:,} pesanan, target {args.orders:,}.")


def order_state(spark, run_root):
    source = (
        spark.readStream.schema(EVENT_SCHEMA)
        .option("header", True).option("maxFilesPerTrigger", 1)
        .csv(f"{run_root}/inbox")
    )
    valid = F.coalesce(
        (F.col("order_id") > 0) & (F.col("user_id") > 0)
        & F.col("order_number").between(1, ANCHOR_ORDER)
        & F.col("order_dow").between(0, 6) & F.col("order_hour_of_day").between(0, 23)
        & ((F.col("order_number") == 1) | F.col("days_since_prior_order").between(0, 30))
        & (F.col("basket_size") > 0)
        & F.col("reordered_items").between(F.lit(0), F.col("basket_size"))
        & (F.col("cycle") > 0) & F.col("cycle_time").isNotNull() & (F.col("file_seq") > 0),
        F.lit(False),
    )
    checked = source.withColumn("valid", valid).observe(
        "quality", F.count("*").alias("received"),
        F.count(F.when(~F.col("valid"), 1)).alias("invalid"),
        F.max("file_seq").alias("file_seq"),
    )
    slots = [
        F.min(F.when(F.col("order_number") == number, F.struct("file_seq", *REPLAY_COLUMNS)))
        .alias(f"order_{number}")
        for number in range(1, ANCHOR_ORDER + 1)
    ]
    return (
        checked.filter("valid").withWatermark("cycle_time", "10 minutes")
        .groupBy(F.window("cycle_time", "5 minutes"), "cycle", "user_id")
        .agg(F.min("file_seq").alias("first_file"), F.max("file_seq").alias("last_file"), *slots)
    )


def score_updates(updates, batch_id, model, run_root, metrics):
    # Materialize the stateful output once. Subsequent actions use a batch DataFrame.
    snapshot = f"{run_root}/latest_state_updates"
    updates.write.mode("overwrite").parquet(snapshot)
    updates = updates.sparkSession.read.parquet(snapshot)
    order_slots = [F.col(f"order_{number}") for number in range(1, ANCHOR_ORDER + 1)]
    slot_files = [slot.getField("file_seq") for slot in order_slots]
    last_file = F.col("last_file")
    present = sum(slot.isNotNull().cast("int") for slot in order_slots)
    new_orders = sum(F.coalesce((seq == last_file).cast("int"), F.lit(0)) for seq in slot_files)
    ready = (present == ANCHOR_ORDER) & (F.greatest(*slot_files) == last_file)
    updates.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        summary = updates.agg(
            F.coalesce(F.sum(new_orders), F.lit(0)).alias("new_orders"),
            F.count(F.when(F.col("first_file") == last_file, 1)).alias("new_customers"),
            F.count(F.when(ready, 1)).alias("scored"),
        ).first().asDict()
        examples = []
        if summary["scored"]:
            histories = (
                updates.filter(ready)
                .select("cycle", F.explode(F.array(*order_slots)).alias("order"))
                .select("cycle", "order.*")
            )
            features = features_from_orders(histories, ("cycle", "user_id"))
            predictions = model.transform(features).select(
                "cycle", "user_id",
                F.lit(batch_id).alias("batch_id"),
                vector_to_array("probability")[1].alias("prob_kembali_kurang_30_hari"),
                F.col("prediction").cast("int").alias("prediction"),
            ).persist(StorageLevel.MEMORY_AND_DISK)
            try:
                predictions.write.mode("overwrite").parquet(f"{run_root}/predictions/batch_{batch_id:012d}")
                examples = [
                    row.asDict() for row in predictions.orderBy(
                        "prob_kembali_kurang_30_hari", "user_id"
                    ).limit(12).collect()
                ]
            finally:
                predictions.unpersist()
        metrics.record_update(batch_id, summary, examples)
    finally:
        updates.unpersist()


def run(args):
    run_id = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S-") + uuid4().hex[:8]
    run_root = f"{HDFS}/streaming/{run_id}"
    metrics = DashboardMetrics(args.output / run_id / "dashboard.json", run_id, args)
    spark = (
        SparkSession.builder.appName(f"Instacart-streaming-{run_id}")
        .master("spark://spark-master:7077")
        .config("spark.cores.max", "2").config("spark.executor.cores", "2")
        .config("spark.executor.memory", "1200m").config("spark.driver.memory", "640m")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.streaming.stateStore.providerClass",
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
        .getOrCreate()
    )
    stop = threading.Event()
    errors = []
    producer = None
    query = None
    try:
        print(f"Run {run_id}. Menyiapkan replay dan model, tunggu Spark Worker.", flush=True)
        sc = spark.sparkContext
        ready_by = time.monotonic() + 45
        while sc._jsc.sc().getExecutorIds().isEmpty():
            if time.monotonic() >= ready_by:
                raise RuntimeError("Spark Worker belum memberi executor. Hentikan sesi Spark lain sebelum mencoba lagi.")
            time.sleep(0.5)
        hdfs_path = sc._jvm.org.apache.hadoop.fs.Path
        hdfs_fs = hdfs_path(run_root).getFileSystem(sc._jsc.hadoopConfiguration())
        for directory in ("inbox", "staging"):
            hdfs_fs.mkdirs(hdfs_path(f"{run_root}/{directory}"))
        if not hdfs_fs.exists(hdfs_path(MODEL_PATH)):
            raise RuntimeError("Jalankan Step 08 sampai sel penyimpanan GBT sebelum memulai streaming.")
        model = PipelineModel.load(MODEL_PATH)
        if model.stages[0].getInputCols() != FEATURE_COLUMNS:
            raise RuntimeError("Skema fitur model GBT berbeda dari pipeline replay.")
        with tempfile.TemporaryDirectory(prefix="instacart-replay-") as folder:
            replay_file = Path(folder) / "prepared.csv"
            prepare_replay(spark, hdfs_fs, hdfs_path, run_root, replay_file, args.orders)
            query = (
                order_state(spark, run_root).writeStream
                .outputMode("update")
                .option("checkpointLocation", f"{run_root}/checkpoint")
                .trigger(processingTime="2 seconds")
                .foreachBatch(lambda data, batch: score_updates(data, batch, model, run_root, metrics))
                .start()
            )
            metrics.status("running")
            print(f"Replay dimulai. Dashboard membaca {metrics.file}", flush=True)

            def publish():
                try:
                    replay(args, replay_file, hdfs_fs, hdfs_path, run_root, metrics, stop)
                except Exception as error:
                    errors.append(error)

            producer = threading.Thread(target=publish, name="instacart-replay")
            producer.start()
            drained_at = None
            try:
                while query.isActive:
                    for progress in query.recentProgress:
                        metrics.progress(json.loads(progress.json))
                    if errors:
                        raise errors[0]
                    if not producer.is_alive():
                        if metrics.state["processed"] >= metrics.state["sent"]:
                            metrics.status("completed")
                            print(f"Selesai: {metrics.state['processed']:,} pesanan dan "
                                  f"{metrics.state['scored']:,} skor GBT.", flush=True)
                            break
                        if drained_at is None:
                            drained_at = time.monotonic()
                        if time.monotonic() - drained_at > args.drain_timeout:
                            raise RuntimeError("Antrean belum habis dalam batas waktu drain.")
                    time.sleep(0.5)
                else:
                    raise RuntimeError(f"Query berhenti sebelum selesai: {query.exception()}")
            finally:
                stop.set()
                producer.join()
    except KeyboardInterrupt:
        metrics.status("stopped", "Replay dihentikan.")
    except Exception as error:
        message = str(error).splitlines()[0] if str(error) else type(error).__name__
        metrics.status("error", message[:400])
        raise
    finally:
        try:
            if query is not None and query.isActive:
                query.stop()
        finally:
            spark.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--orders", type=int, default=200_000, help="Pesanan per putaran replay")
    parser.add_argument("--batch-size", type=int, default=10_000, help="Pesanan per file HDFS")
    parser.add_argument("--interval", type=float, default=2.0, help="Jeda pengiriman antarfile dalam detik")
    parser.add_argument("--cycles", type=int, default=0, help="Jumlah putaran; 0 berjalan hingga dihentikan")
    parser.add_argument("--drain-timeout", type=int, default=600, help="Batas tunggu antrean setelah replay selesai")
    parser.add_argument("--output", type=Path, default=OUTPUT, help="Direktori artefak dashboard")
    args = parser.parse_args()
    if not 3 <= args.orders <= 618_627 or args.batch_size < 1 or args.interval <= 0:
        parser.error("Gunakan 3–618.627 pesanan, batch positif, dan interval positif.")
    if args.cycles < 0 or args.drain_timeout < 1:
        parser.error("Gunakan siklus nonnegatif dan batas drain positif.")
    run(args)


if __name__ == "__main__":
    main()
