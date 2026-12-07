# Final Big Data — Segmentasi Pelanggan Instacart (HDFS + Spark MLlib)

Lingkungan sesuai brief (`Brief_Segmentasi_Instacart_BigData.pdf`): Docker Compose berisi
HDFS NameNode + DataNode, Spark Master + Worker, dan JupyterLab (PySpark) sebagai tempat kerja.

```
~/final-bigdata
├── docker-compose.yml        # definisi 5 container
├── .env                      # core/RAM worker, token Jupyter
├── docker/
│   ├── hadoop/hadoop.env     # core-site & hdfs-site (fs.defaultFS = hdfs://namenode:9000)
│   └── spark/                # Dockerfile (Spark 4.1.4 + Python libs + JupyterLab), spark-defaults.conf
├── data/raw/                 # 6 CSV Instacart dari Kaggle (sumber lokal, read-only di container)
├── hdfs/                     # penyimpanan fisik HDFS (namenode metadata + datanode blocks)
├── notebooks/                # 00 (cek) + 01..06 kerangka tugas per tahap brief
│   └── mllib_stat.py         # wrapper ANOVATest/FValueTest (tidak tersedia di pyspark.ml.stat)
├── output/                   # simpan grafik/CSV kecil untuk laporan di sini
├── scripts/                  # start / stop / status / upload_hdfs / download_dataset / hdfs
└── make_notebooks.py         # generator kerangka notebook (JANGAN dijalankan ulang kalau notebook sudah diisi — akan menimpa)
```

## Versi
| Komponen | Versi |
|---|---|
| Hadoop (HDFS) | 3.4.2 (`apache/hadoop`) |
| Spark + MLlib | 4.1.4, Scala 2.13, Java 21 (`apache/spark`) |
| Python | 3.10 (sama di driver & executor) |
| Lib Python | numpy, pandas, pyarrow, scipy, matplotlib, seaborn, jupyterlab |

## Pemakaian harian
```bash
cd ~/final-bigdata
./scripts/start.sh     # nyalakan cluster + tampilkan URL
./scripts/status.sh    # cek status + URL
./scripts/stop.sh      # matikan (data HDFS tetap tersimpan)
./scripts/hdfs.sh dfs -ls -h /instacart/raw   # perintah hdfs apa saja
```

Container memakai `restart: unless-stopped`, jadi akan hidup lagi otomatis saat VM/Docker restart.

## URL (ganti IP kalau berbeda)
| Layanan | URL |
|---|---|
| JupyterLab | http://100.80.26.100:8888/lab?token=bigdata |
| HDFS NameNode UI | http://100.80.26.100:9870 |
| Spark Master UI | http://100.80.26.100:8080 |
| Spark Worker UI | http://100.80.26.100:8081 |
| Spark App UI (DAG/stage) | http://100.80.26.100:4040 — hanya aktif selama SparkSession di notebook hidup |

## Zona HDFS (brief §5)
| Path | Isi | Status |
|---|---|---|
| `/instacart/raw` | 6 CSV asli | **sudah terisi** |
| `/instacart/curated` | hasil join, Parquet partisi `eval_set` | kosong → notebook 02 |
| `/instacart/features` | `user_features` | kosong → notebook 03 |
| `/instacart/output` | label cluster, profil, aturan, hasil uji | kosong → notebook 04–05 |

Dari notebook, path lengkapnya `hdfs://namenode:9000/instacart/...` (variabel `RAW`, `CURATED`, `FEATURES`, `OUTPUT`
sudah disiapkan di sel pertama setiap notebook).

## Urutan pengerjaan (brief §10)
| No | Notebook | Kegiatan |
|---|---|---|
| 1 | `01_ingest.ipynb` | skema eksplisit, baca CSV dari HDFS, validasi jumlah baris |
| 2 | `02_eda_curate.ipynb` | EDA Spark SQL, join, simpan Parquet ke `/instacart/curated` |
| 3 | `03_fitur_praproses.ipynb` | ±35 fitur per user → `/instacart/features/user_features` |
| 4 | `04_clustering.ipynb` | Scaler, KMeans k=2..10, silhouette/elbow, BisectingKMeans, GMM |
| 5 | `05_interpretasi_hipotesis.ipynb` | profil segmen, RF importance, ANOVA/Chi-square H1–H3, FPGrowth H4, visualisasi |
| 6 | `06_eksperimen_kinerja.ipynb` | CSV vs Parquet, shuffle partitions, cache vs no-cache, Spark UI |

Kalau mau mendokumentasikan langkah upload ke HDFS untuk laporan, jalankan ulang `./scripts/upload_hdfs.sh`
(memakai `hdfs dfs -put -f`, aman diulang).

## Catatan penting: ANOVATest
Brief menyebut `ANOVATest` dari `pyspark.ml.stat`, padahal kelas itu **hanya ada di MLlib Scala**, tidak diekspos ke Python
(PySpark hanya punya `ChiSquareTest`, `Correlation`, `KolmogorovSmirnovTest`, `Summarizer`). Wrapper-nya sudah disiapkan:

```python
from mllib_stat import ANOVATest          # notebooks/mllib_stat.py
ANOVATest.test(df, "features", "cluster_double").show(truncate=False)
ANOVATest.test(df, "features", "cluster_double", flatten=True)   # 1 baris per fitur
```
Hasilnya sama persis dengan ANOVATest MLlib (dijalankan di JVM/cluster). Label harus numerik (cast cluster ke double).

## Resource & tuning
VM punya RAM 7,4 GB, jadi pembagiannya: NameNode/DataNode masing-masing heap 512 MB, Spark Master 512 MB,
Worker 3 GB (1 executor 2,4 GB, 8 core), driver Jupyter 1 GB.

- **Satu SparkSession aktif dalam satu waktu.** Worker cuma punya 1 slot executor. Kalau notebook lain masih memegang
  session, job baru akan menunggu ("Initial job has not accepted any resources"). Jalankan `spark.stop()`
  (sel terakhir tiap notebook) atau restart kernel sebelum pindah notebook.
- Ubah RAM/core worker di `.env`, lalu `docker compose up -d`.
- Ubah default session di `docker/spark/spark-defaults.conf` (rebuild: `docker compose up -d --build`), atau per notebook:
  `SparkSession.builder.config("spark.sql.shuffle.partitions", 32)`.
- Kalau driver kehabisan memori saat `toPandas()`, ambil sampel dulu (`.sample(0.05)`), atau naikkan
  `spark.driver.memory` lewat `.config(...)` **sebelum** session pertama dibuat di kernel itu.

## Troubleshooting
| Gejala | Solusi |
|---|---|
| Jupyter tidak bisa dibuka | `./scripts/status.sh`, lalu `docker logs jupyter` |
| `SafeModeException` | tunggu sebentar setelah start, atau `./scripts/hdfs.sh dfsadmin -safemode leave` |
| Job menggantung tanpa progress | ada SparkSession lain yang masih hidup; cek http://IP:8080 → Running Applications, lalu kill |
| Ingin reset HDFS total | `./scripts/stop.sh && sudo rm -rf hdfs/* && ./scripts/start.sh && ./scripts/upload_hdfs.sh` |
| Download ulang dataset | `rm data/instacart.zip && ./scripts/download_dataset.sh` |

## Dashboard streaming dan prediksi GBT

Jalankan Step 08 sampai sel **Simpan model untuk inferensi streaming** untuk membuat model GBT dan VectorAssembler di `/instacart/models/gbt_kembali_v1`. Hentikan SparkSession notebook yang masih memegang executor sebelum menjalankan pipeline.

Di terminal Ubuntu pertama, jalankan satu putaran replay 200.000 pesanan:

```bash
docker exec -it jupyter python3 /home/kuro/work/notebooks/streaming_pipeline.py --cycles 1
```

Hilangkan `--cycles 1` untuk replay berulang sampai dihentikan dengan Ctrl+C. Pengirim file berjalan independen dari Spark. Gunakan `--orders`, `--batch-size`, dan `--interval` untuk mengubah volume per putaran, jumlah pesanan per file, dan jeda pengiriman.

Di terminal Ubuntu kedua, jalankan server dashboard dan buka `http://localhost:8501`:

```bash
python3 notebooks/streaming_dashboard.py
```

Spark menggabungkan pesanan CSV dan statistik item Parquet sebelum replay. Saat file masuk, Spark memvalidasi pesanan, mempertahankan riwayat per pelanggan, dan memakai GBT untuk memberi skor setelah tiga pesanan pertama lengkap. Dashboard menampilkan volume, laju input dan pemrosesan, antrean, kualitas data, dan contoh skor. Waktu putaran yang dipakai watermark bersifat sintetis. Jeda pada dashboard diukur dengan jam aktual dari publikasi file sampai Spark selesai memproses batch.

Checkpoint, file replay, dan prediksi Parquet disimpan di `/instacart/streaming/<run_id>/`. Setiap pemanggilan membuat run baru. Ringkasan dashboard tersimpan di `output/streaming/<run_id>/dashboard.json`, sehingga bisa dibuka kembali setelah replay selesai. Angka yang berulang pada mode kontinu berasal dari pemutaran ulang pelanggan yang sama, dan artefak HDFS bertambah selama proses berjalan.
