"""Generate kerangka notebook 00-06 sesuai brief. Jalankan: python make_notebooks.py"""
import json, os

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "notebooks")
os.makedirs(OUT, exist_ok=True)


def md(s):
    return {"cell_type": "markdown", "metadata": {}, "source": s.strip("\n")}


def code(s=""):
    return {"cell_type": "code", "metadata": {}, "execution_count": None,
            "outputs": [], "source": s.strip("\n")}


def save(name, cells):
    nb = {"cells": cells, "metadata": {
        "kernelspec": {"display_name": "Python 3 (ipykernel)", "language": "python", "name": "python3"},
        "language_info": {"name": "python"}}, "nbformat": 4, "nbformat_minor": 5}
    with open(os.path.join(OUT, name), "w", encoding="utf-8") as f:
        json.dump(nb, f, indent=1, ensure_ascii=False)
    print("wrote", name)


def session(app, extra=""):
    return code(f'''
from pyspark.sql import SparkSession, functions as F, types as T

spark = (SparkSession.builder
         .appName("{app}")
{extra}         .getOrCreate())

HDFS = "hdfs://namenode:9000/instacart"
RAW, CURATED, FEATURES, OUTPUT = (f"{{HDFS}}/{{z}}" for z in ["raw", "curated", "features", "output"])
spark
''')


STOP = code("# Matikan SparkSession agar resource executor dilepas untuk notebook lain\nspark.stop()")

# ---------------------------------------------------------------- 00
save("00_cek_lingkungan.ipynb", [
    md("""
# 00 · Cek Lingkungan
Notebook ini **hanya untuk verifikasi setup** (sudah dijalankan saat setup). Jalankan ulang kapan saja untuk
memastikan Spark ↔ HDFS ↔ MLlib tersambung. Tidak perlu masuk ke laporan.
"""),
    session("00-cek-lingkungan"),
    code('''
import sys, pyspark, numpy, pandas, pyarrow, scipy, matplotlib, seaborn
print("Python  :", sys.version.split()[0])
print("Spark   :", spark.version, "| master:", spark.sparkContext.master)
for m in (pyspark, numpy, pandas, pyarrow, scipy, matplotlib, seaborn):
    print(f"{m.__name__:<8}: {m.__version__}")
print("Executor:", spark.sparkContext._jsc.sc().getExecutorMemoryStatus().size() - 1, "aktif")
'''),
    code('''
# File CSV mentah di HDFS
jvm = spark.sparkContext._jvm
fs = jvm.org.apache.hadoop.fs.FileSystem.get(spark.sparkContext._jsc.hadoopConfiguration())
for st in fs.listStatus(jvm.org.apache.hadoop.fs.Path(RAW)):
    print(f"{st.getLen()/1e6:>9.1f} MB  {st.getPath().getName()}")
'''),
    code('''
# Baca cepat dari HDFS (inferSchema hanya untuk cek; di Tahap 1 pakai skema eksplisit)
for name in ["aisles", "departments", "products"]:
    df = spark.read.csv(f"{RAW}/{name}.csv", header=True)
    print(name, df.count())
'''),
    code('''
# Uji kecil MLlib: KMeans, ANOVATest, ChiSquareTest, FPGrowth
from pyspark.ml.linalg import Vectors
from pyspark.ml.clustering import KMeans
from pyspark.ml.stat import ChiSquareTest
from pyspark.ml.fpm import FPGrowth
from mllib_stat import ANOVATest   # wrapper JVM, lihat notebooks/mllib_stat.py

pts = spark.createDataFrame([(Vectors.dense([0.0, 0.1]), 0.0), (Vectors.dense([0.2, 0.0]), 0.0),
                             (Vectors.dense([9.0, 9.1]), 1.0), (Vectors.dense([9.2, 8.9]), 1.0)],
                            ["features", "label"])
print("KMeans centers:", KMeans(k=2, seed=42).fit(pts).clusterCenters())
print("ANOVA p-values:", ANOVATest.test(pts, "features", "label").first().pValues)
print("Chi2  p-values:", ChiSquareTest.test(pts, "features", "label").first().pValues)
baskets = spark.createDataFrame([(["a", "b"],), (["a", "b", "c"],), (["a", "c"],)], ["items"])
FPGrowth(itemsCol="items", minSupport=0.5, minConfidence=0.5).fit(baskets).associationRules.show()
'''),
    code('''
# Cek tulis ke HDFS + plot
spark.range(10).write.mode("overwrite").parquet(f"{OUTPUT}/_smoke_test")
print("rows dibaca ulang:", spark.read.parquet(f"{OUTPUT}/_smoke_test").count())

import matplotlib.pyplot as plt
plt.figure(figsize=(4, 2)); plt.plot(range(10)); plt.title("matplotlib OK"); plt.show()
'''),
    STOP,
])

# ---------------------------------------------------------------- 01
save("01_ingest.ipynb", [
    md("""
# 01 · Ingest — CSV mentah di HDFS → DataFrame
**Brief §7 Tahap 1 · §10 Langkah 1**

CSV sudah di-upload ke `hdfs://namenode:9000/instacart/raw` (pakai `./scripts/upload_hdfs.sh`).
Kalau mau dokumentasi `hdfs dfs -put` untuk laporan, jalankan ulang script itu / perintahnya di terminal VM.

**Target notebook ini**
1. Definisikan **skema eksplisit** (`StructType`) untuk 6 tabel — *jangan* `inferSchema`.
2. Baca keenam CSV dari `RAW` dengan skema tersebut.
3. Cek jumlah baris tiap tabel vs tabel di brief §3 (orders 3.421.083, prior 32.434.489, ...).
4. Cek null (khususnya `days_since_prior_order`) dan `printSchema()`.
"""),
    session("01-ingest"),
    md("## 1. Skema eksplisit"),
    code("# TODO: schema_orders = T.StructType([...]) dst. untuk 6 tabel\n"),
    md("## 2. Baca CSV dari HDFS"),
    code("# TODO: orders = spark.read.csv(f\"{RAW}/orders.csv\", header=True, schema=schema_orders)\n"),
    md("## 3. Validasi jumlah baris & skema"),
    code(),
    md("## 4. Cek null / nilai aneh"),
    code(),
    STOP,
])

# ---------------------------------------------------------------- 02
save("02_eda_curate.ipynb", [
    md("""
# 02 · EDA singkat & Curate → Parquet
**Brief §5 (zona HDFS) · §7 Tahap 2 · §10 Langkah 2**

**Target**
1. EDA singkat dengan Spark SQL (`createOrReplaceTempView`): distribusi `order_dow`, `order_hour_of_day`,
   `days_since_prior_order`, ukuran keranjang, jumlah pesanan per user, top department/aisle.
2. Join `order_products__prior` (+ `train`) dengan `orders`, `products`, `departments` (dan `aisles`).
3. Simpan hasil ke `CURATED` dalam format **Parquet, partisi per `eval_set`**.
4. Catat temuan EDA (markdown) untuk laporan.
"""),
    session("02-eda-curate"),
    md("## 1. Load tabel (salin skema dari notebook 01)"),
    code(),
    md("## 2. EDA dengan Spark SQL"),
    code(),
    md("## 3. Join & simpan Parquet ke /instacart/curated"),
    code("# TODO: curated.write.mode(\"overwrite\").partitionBy(\"eval_set\").parquet(f\"{CURATED}/order_items\")\n"),
    md("## 4. Catatan EDA\n- ..."),
    STOP,
])

# ---------------------------------------------------------------- 03
save("03_fitur_praproses.ipynb", [
    md("""
# 03 · Rekayasa Fitur per Pengguna
**Brief §6 · §7 Tahap 3–4 · §10 Langkah 3**

Semua fitur dari data **prior**, `groupBy("user_id")`. Pesanan pertama (jeda kosong) dikecualikan dari fitur jeda.

| Kelompok | Fitur |
|---|---|
| Frekuensi | `n_orders` |
| Ritme | `avg_days_between`, `std_days_between`, `share_gap_30` |
| Keranjang | `avg_basket`, `std_basket` |
| Loyalitas | `reorder_ratio` (tanpa pesanan pertama) |
| Variasi | `n_distinct_products`, `distinct_ratio` |
| Waktu | `avg_hour`, `share_morning`, `share_afternoon`, `share_evening`, `share_night`, `share_dow_0`, `share_dow_1` |
| Komposisi | `dept_share_1` … `dept_share_21` (pivot departemen) |

**Target**: tabel ±206 ribu baris × ±35 fitur → `FEATURES/user_features` (Parquet) + statistik deskriptif.
`log1p` untuk `n_orders`, `avg_basket`, `n_distinct_products` (bisa di sini atau di notebook 04).
"""),
    session("03-fitur"),
    md("## 1. Load curated"),
    code(),
    md("## 2. Fitur level pesanan → level user"),
    code(),
    md("## 3. Pivot dept_share_*"),
    code(),
    md("## 4. Gabung, cek, simpan ke /instacart/features/user_features"),
    code(),
    md("## 5. Statistik deskriptif"),
    code(),
    STOP,
])

# ---------------------------------------------------------------- 04
save("04_clustering.ipynb", [
    md("""
# 04 · Clustering & Pemilihan k
**Brief §7 Tahap 4–6 · §10 Langkah 4**

**Target**
1. `VectorAssembler` → `StandardScaler(withMean=True, withStd=True)`; `X.cache()`.
2. KMeans k = 2…10 → silhouette (`ClusteringEvaluator`) + elbow (`summary.trainingCost`) → grafik.
3. Bandingkan di k terpilih: `BisectingKMeans`, `GaussianMixture` (stabilitas segmen).
4. Simpan label cluster final ke `OUTPUT`.

Kerangka kode inti ada di brief §7 (halaman 4).
"""),
    session("04-clustering"),
    md("## 1. Praproses"),
    code(),
    md("## 2. Pilih k (silhouette + elbow)"),
    code(),
    md("## 3. Plot silhouette & elbow"),
    code("import matplotlib.pyplot as plt\n"),
    md("## 4. Bandingkan BisectingKMeans & GaussianMixture"),
    code(),
    md("## 5. Simpan label cluster final"),
    code(),
    STOP,
])

# ---------------------------------------------------------------- 05
save("05_interpretasi_hipotesis.ipynb", [
    md("""
# 05 · Interpretasi, Uji Hipotesis, FPGrowth
**Brief §4 · §7 Tahap 7–10 · §9 · §10 Langkah 5**

**Target**
1. Profil segmen: rata-rata fitur per cluster, ukuran, beri nama segmen.
2. `RandomForestClassifier` (label = cluster) → top-10 `featureImportances`.
3. **H1** ANOVATest semua fitur numerik · **H2** dept_share_* (ANOVA + selisih rata-rata) ·
   **H3** jam dominan diskret → ChiSquareTest · **H4** FPGrowth per cluster level aisle
   (minSupport ±0,01, minConfidence ±0,2) → top-10 aturan, rata-rata lift, jumlah aturan.
4. Laporkan **besar efek**, bukan hanya p-value (α = 0,05).

> ⚠️ `ANOVATest` **tidak ada** di `pyspark.ml.stat` (hanya ada di Scala). Pakai wrapper yang sudah disiapkan:
> `from mllib_stat import ANOVATest` → `ANOVATest.test(df, "features", "label")` (antarmuka sama dengan `ChiSquareTest`).
> `ChiSquareTest` tetap dari `pyspark.ml.stat`.
5. Visualisasi: PCA(k=2) → sampel ke pandas → scatter; radar profil; bar dept_share.
6. Rekomendasi bisnis 1–2 aksi per segmen.
"""),
    session("05-interpretasi"),
    md("## 1. Profil segmen"),
    code(),
    md("## 2. Random Forest — fitur pembeda"),
    code(),
    md("## 3. H1 — ANOVA"),
    code(),
    md("## 4. H2 — Komposisi departemen"),
    code(),
    md("## 5. H3 — Chi-square waktu belanja"),
    code(),
    md("## 6. H4 — FPGrowth per cluster (level aisle)"),
    code(),
    md("## 7. Visualisasi"),
    code(),
    md("## 8. Rekomendasi bisnis\n- ..."),
    STOP,
])

# ---------------------------------------------------------------- 06
save("06_eksperimen_kinerja.ipynb", [
    md("""
# 06 · Eksperimen Kinerja (Aspek Big Data)
**Brief §8 · §10 Langkah 6**

**Target**
1. **CSV vs Parquet**: waktu baca + join tabel 32 juta baris, ukuran file di HDFS
   (`hdfs dfs -du -h /instacart/raw /instacart/curated`).
2. **Jumlah partisi**: waktu agregasi fitur dengan `spark.sql.shuffle.partitions` = 8, 32, 64, 200.
   Catatan: matikan AQE (`spark.sql.adaptive.enabled=false`) agar jumlah partisi benar-benar dipakai.
3. **Cache vs tanpa cache**: waktu loop 9× fit KMeans dengan dan tanpa `X.cache()`.
4. **Spark UI**: screenshot DAG & stage join terbesar di `http://<ip-vm>:4040`.

Tips: panggil `spark.catalog.clearCache()` di antara percobaan dan ulangi tiap percobaan ≥2× (ambil median).
"""),
    session("06-eksperimen"),
    code('''
import time
def timeit(label, fn, repeat=2):
    ts = []
    for _ in range(repeat):
        t0 = time.perf_counter(); fn(); ts.append(time.perf_counter() - t0)
    print(f"{label:<40} {min(ts):8.2f} s  (runs: {[round(t, 2) for t in ts]})")
    return ts
'''),
    md("## 1. CSV vs Parquet"),
    code(),
    md("## 2. shuffle.partitions = 8, 32, 64, 200"),
    code(),
    md("## 3. Cache vs tanpa cache"),
    code(),
    md("## 4. Ringkasan hasil (tabel)"),
    code(),
    STOP,
])
