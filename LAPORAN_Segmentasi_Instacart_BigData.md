# Laporan Akhir Proyek Big Data
## Segmentasi Pelanggan Instacart Berdasarkan Perilaku Belanja Menggunakan HDFS dan Apache Spark MLlib

| Identitas | Keterangan |
|---|---|
| **Nama** | Muhammad Fariq Faqih |
| **NIM** | 24051204084 |
| **Program Studi** | S1 Teknik Informatika, Universitas Negeri Surabaya (UNESA) |
| **Kelas** | TI 2024C |
| **Dataset** | Instacart Market Basket Analysis (Kaggle) |
| **Lingkungan** | Docker Compose: Apache Hadoop HDFS 3.4.2 + Apache Spark 4.1.4 (PySpark & MLlib) |

---

## 1. Ringkasan Eksekutif

Proyek ini membangun *pipeline* Big Data *end-to-end* untuk mengelompokkan **206.209 pengguna Instacart** berdasarkan riwayat transaksi mereka yang mencakup **3.421.083 pesanan** dan **32.434.489 baris produk pesanan sebelumnya (`prior`)** dari enam tabel relasional. Seluruh data mentah disimpan di **Hadoop Distributed File System (HDFS)**, dikurasi ke format kolumnar **Apache Parquet**, diagregasi menjadi **37 fitur perilaku numerik per pengguna** menggunakan Spark SQL/DataFrame API, lalu dimodelkan secara terdistribusi menggunakan **Apache Spark MLlib**.

Hasil evaluasi pemilihan jumlah klaster ($k = 2 \dots 10$) dengan KMeans menunjukkan konfigurasi optimal pada **$k = 2$** dengan **skor Silhouette tertinggi sebesar `0,1244`** dan tingkat stabilitas lintas algoritma yang sangat tinggi terhadap BisectingKMeans (**Adjusted Rand Index = `0,9987`** atau **99,97% kesepakatan label** pada 206.143 dari 206.209 pengguna). Kedua segmen yang terbentuk memiliki kontras perilaku yang tajam dan tervalidasi secara statistik ($\alpha = 0{,}05$):

1. **Cluster 0 — *Pelanggan Rutin & Loyal Produk Segar* (`97.867` pengguna / `47,46%`):** Berbelanja rata-rata **25,70 kali** (`3,98×` lebih sering), jeda antar pesanan pendek (**10,72 hari**, porsi jeda $\ge 30$ hari hanya **7,11%**), ukuran keranjang lebih besar (**11,28 item**), rasio pembelian ulang sangat tinggi (**63,32%**), lebih rajin berbelanja pagi (**34,69%**), didominasi departemen produk segar (`produce` **30,29%** & `dairy eggs` **16,86%**), serta menghasilkan **793 aturan asosiasi** keranjang yang konsisten (*average confidence* **53,56%**).
2. **Cluster 1 — *Pelanggan Jarang & Eksploratif* (`108.342` pengguna / `52,54%`):** Berbelanja rata-rata **6,46 kali**, jeda antar pesanan panjang (**19,26 hari**, dengan **37,07%** pesanan berjeda $\ge 30$ hari), ukuran keranjang **8,75 item**, rasio pembelian ulang rendah (**36,03%**), rasio variasi produk unik per item tinggi (`distinct_ratio` **0,7115**), serta memiliki proporsi relatif lebih besar pada produk tahan lama (`household` `1,76×`, `pantry` `1,28×`, `frozen` `1,15×`, `canned goods` `1,19×`).

Pada eksperimen CSV dan Parquet dengan 2 core, waktu median agregasi 32,4 juta baris turun dari **23,72 detik** menjadi **1,12 detik**, dengan rasio waktu **21,23×**. Dalam eksperimen partisi terpisah pada 8 core, konfigurasi **32 partisi** mencatat waktu terendah dari empat konfigurasi yang diuji.

---

## 2. Latar Belakang dan Rumusan Masalah

### 2.1 Latar Belakang
Platform belanja kebutuhan harian daring (*online grocery*) melayani basis pengguna dengan pola konsumsi yang heterogen: sebagian pelanggan menjadikan platform sebagai saluran belanja mingguan rutin untuk bahan segar, sementara sebagian lainnya hanya berbelanja sesekali saat membutuhkan stok tertentu. Perlakuan pemasaran, rekomendasi produk, dan penjadwalan promosi yang seragam (*one-size-fits-all*) menjadi tidak efisien. Segmentasi berbasis perilaku transaksional aktual memungkinkan strategi retensi dan *cross-selling* yang dipersonalisasi untuk setiap kelompok.

### 2.2 Mengapa Termasuk Permasalahan Big Data?
- **Volume:** Tabel `order_products__prior` memuat **32.434.489 baris** item transaksi dan tabel `orders` memuat **3.421.083 baris**. Operasi *shuffle join* puluhan juta baris diikuti agregasi multi-dimensi dan penambangan *frequent itemsets* (FP-Growth) membutuhkan pemrosesan terdistribusi lintas partisi dan manajemen memori eksplisit.
- **Variety (Relasional):** Data tersebar di **6 tabel relasional** (`orders`, `order_products__prior`, `order_products__train`, `products`, `aisles`, `departments`) dengan tipe skema berbeda, nilai kosong struktural pada pesanan pertama, serta karakter kutip khusus pada teks nama produk.

### 2.3 Rumusan Masalah
1. Fitur perilaku apa saja yang dapat diturunkan dari log transaksi untuk merepresentasikan pola belanja seorang pelanggan?
2. Berapa jumlah segmen ($k$) yang paling optimal dan bagaimana karakteristik perilaku tiap segmen?
3. Apakah terdapat perbedaan yang signifikan secara statistik maupun praktis (besar efek) dalam ritme, waktu belanja, dan komposisi departemen antar segmen?
4. Kombinasi produk (*association rules*) apa yang menjadi ciri khas keranjang belanja tiap segmen?

---

## 3. Arsitektur Sistem dan Zona Penyimpanan HDFS

Seluruh ekosistem dijalankan menggunakan **Docker Compose** di atas mesin virtual Linux (total RAM **7,4 GB**, Swap **2,0 GB**) yang terdiri atas lima *container* terisolasi dalam satu jaringan internal:

```mermaid
flowchart LR
    CSV["Kaggle CSV Lokal<br/>6 tabel (681 MB)"] -->|upload_hdfs.sh| RAW["HDFS /instacart/raw<br/>(NameNode + DataNode)"]
    RAW -->|01 Ingest & 02 Curate| CUR["HDFS /instacart/curated<br/>Parquet (partisi eval_set)"]
    CUR -->|03 Rekayasa Fitur| FEAT["HDFS /instacart/features<br/>user_features (206.209 x 37)"]
    FEAT -->|04 Clustering| OUT["HDFS /instacart/output<br/>Label Cluster, Profil, Rules"]
    CUR -->|05 FPGrowth Level Aisle| OUT
    OUT -->|05 & 06 Evaluasi| REP["Folder output/<br/>Grafik PNG & Tabel CSV"]
```

### 3.1 Spesifikasi Layanan Klaster
| Container | Image / Versi | Peran & Alokasi Resource | Port UI / Layanan |
|---|---|---|---|
| `namenode` | `apache/hadoop:3.4.2` | Pengelola metadata HDFS (`fs.defaultFS = hdfs://namenode:9000`, Heap 512 MB) | `9870` (Web UI), `9000` (RPC) |
| `datanode` | `apache/hadoop:3.4.2` | Penyimpanan blok fisik HDFS (`dfs.replication = 1`, Heap 512 MB) | `9864` |
| `spark-master` | `apache/spark:4.1.4` (Scala 2.13, Java 21) | Koordinator klaster Spark Standalone (Daemon 512 MB) | `8080` (UI), `7077` (RPC) |
| `spark-worker` | `apache/spark:4.1.4` | Eksekutor komputasi terdistribusi (**8 Cores**, Worker 3 GB, Executor `2400m`) | `8081` |
| `jupyter` | `final-bigdata/spark:4.1.4` (Python 3.10.12) | Driver PySpark (`1g` memory, KryoSerializer) & antarmuka kerja JupyterLab | `8888` (Lab), `4040` (App UI) |

### 3.2 Arsitektur Zona Data Lake di HDFS
| Zona HDFS | Format | Isi & Peran dalam Pipeline |
|---|---|---|
| `/instacart/raw` | CSV | Enam file CSV mentah asli dari Kaggle (`680,3 MB`). |
| `/instacart/curated` | Parquet | Hasil denormalisasi (*join*) pesanan + item + produk + lorong + departemen, dipartisi berdasarkan `eval_set` (`prior` & `train`, total `33.819.106` baris). |
| `/instacart/features` | Parquet | Tabel `user_features` (`206.209` baris $\times$ `37` fitur numerik + `user_id`). |
| `/instacart/output` | Parquet | Hasil akhir `user_clusters`, `segment_profiles`, dan `association_rules`. |

---

## 4. Ingest Data, Validasi Skema, dan Analisis Data Eksploratif (EDA)

### 4.1 Validasi Ingest dengan Skema Eksplisit (`01_ingest.ipynb`)
Seluruh file CSV dibaca menggunakan definisi `StructType` eksplisit (tanpa `inferSchema`) untuk menghindari pembacaan ganda (*double scan*) pada file puluhan juta baris dan menjamin ketepatan tipe data. Khusus pembacaan `products.csv`, diterapkan parameter `quote='"', escape='"'` untuk menangani nama produk yang memuat ukuran inci dengan pola kutip ganda seperti `Easy Grab 9\""x13\"" Oblong Glass Bakeware`, sehingga tidak terjadi pergeseran kolom.

| Tabel | Jumlah Baris Aktual | Target Brief | Status | Temuan Audit Nilai `null` |
|---|---:|---:|:---:|---|
| `orders.csv` | `3.421.083` | `3.421.083` | Cocok | `206.209` baris `null` pada `days_since_prior_order` (100% berasal dari `order_number == 1`) |
| `order_products__prior.csv` | `32.434.489` | `32.434.489` | Cocok | `0` `null` (`reordered` hanya bernilai `0` atau `1`) |
| `order_products__train.csv` | `1.384.617` | `1.384.617` | Cocok | `0` `null` |
| `products.csv` | `49.688` | `49.688` | Cocok | `0` `null` (parsing kutip berhasil penuh) |
| `aisles.csv` | `134` | `134` | Cocok | `0` `null` |
| `departments.csv` | `21` | `21` | Cocok | `0` `null` |

### 4.2 Temuan Utama EDA dengan Spark SQL (`02_eda_curate.ipynb`)

![Ringkasan EDA Instacart](output/eda_overview.png)

1. **Pola Hari Belanja (`order_dow`):** Dua kode hari tersibuk adalah kode **`0` (`600.905` pesanan / `17,56%`)** dan kode **`1` (`587.478` pesanan / `17,17%`)**, sementara titik terendah ada di kode `4` (`12,46%`). Sesuai catatan dataset Instacart, kode hari tidak didokumentasikan secara resmi namun secara luas diasumsikan `0 = Minggu` dan `1 = Senin` (akhir pekan & awal pekan).
2. **Pola Jam Belanja (`order_hour_of_day`):** Aktivitas belanja terkonsentrasi antara pukul **09.00–16.00** (puncak pada pukul **10.00 sebesar `8,43%`** dan pukul **11.00 sebesar `8,32%`**), serta turun tajam pada dini hari pukul 00.00–05.00 (`< 1%` per jam).
3. **Ritme Jeda Antar Pesanan (`days_since_prior_order`):** Dua frekuensi tertinggi jatuh pada nilai **`30` hari (`369.323` pesanan — batas atas pencatatan "$\ge 30$ hari")** dan **`7` hari (`320.608` pesanan)**, diikuti jeda harian pendek `6, 4, 3, 5, 2` hari. Pola bimodal antara siklus mingguan/harian vs jeda $\ge 30$ hari ini menjadi indikasi awal keberadaan segmen pelanggan rutin vs pelanggan jarang.
4. **Frekuensi Pesanan & Ukuran Keranjang (`prior`):** Dari `206.209` pengguna dan `3.214.874` pesanan `prior`, jumlah pesanan per pengguna memiliki median **9 pesanan** (rata-rata **15,59**, rentang **3–99**), sedangkan ukuran keranjang memiliki median **8 item** (rata-rata **10,09 item**, rentang **1–145 item**) — keduanya miring ke kanan (*right-skewed*).
5. **Dominasi Kategori:** Tiga departemen terbesar dari 32,43 juta item `prior` adalah **`produce` (`29,23%`, *reorder rate* `65,0%`)**, **`dairy eggs` (`16,69%`, *reorder rate* `67,0%`)**, dan **`snacks` (`8,90%`, *reorder rate* `57,4%`)**, sedangkan `pantry` (`5,78%`) memiliki *reorder rate* rendah (`34,7%`). Di tingkat lorong (*aisle*), `fresh fruits` (`3,64 juta` item, *reorder* `71,8%`) dan `fresh vegetables` (`3,42 juta` item) mendominasi, sementara `milk` mencatat *reorder rate* tertinggi (`78,1%`).

---

## 5. Rekayasa Fitur dan Praproses (`03_fitur_praproses.ipynb`)

Seluruh fitur diekstraksi murni dari partisi **`prior`** (`32.434.489` baris) pada level `user_id` sehingga menghasilkan matriks **`206.209` pengguna $\times$ `37` fitur numerik** tanpa satu pun nilai `null` atau `NaN`. Pesanan pertama (`order_number == 1`) dikecualikan secara ketat dari perhitungan fitur jeda (`avg_days_between`, `std_days_between`, `share_gap_30`) dan fitur `reorder_ratio` agar tidak menimbulkan bias nol semu.

### 5.1 Statistik Deskriptif Fitur Perilaku Utama ($N = 206.209$)
| Kelompok | Fitur | Definisi Operasional | Mean | Std | Min | Median | Max |
|---|---|---|---:|---:|---:|---:|---:|
| Frekuensi | `n_orders` | Jumlah pesanan `prior` (`max(order_number)`) | 15,59 | 16,65 | 3,00 | 9,00 | 99,00 |
| Ritme | `avg_days_between` | Rata-rata jeda hari antar pesanan | 15,21 | 7,11 | 0,00 | 14,50 | 30,00 |
| Ritme | `std_days_between` | Simpangan baku jeda hari antar pesanan | 7,40 | 3,75 | 0,00 | 7,77 | 21,21 |
| Ritme | `share_gap_30` | Proporsi pesanan non-pertama dengan jeda $= 30$ hari | 0,2285 | 0,2670 | 0,00 | 0,1304 | 1,00 |
| Keranjang | `avg_basket` | Rata-rata jumlah item per pesanan | 9,95 | 5,86 | 1,00 | 8,93 | 70,25 |
| Keranjang | `std_basket` | Simpangan baku jumlah item per pesanan | 4,27 | 2,68 | 0,00 | 3,78 | 44,75 |
| Loyalitas | `reorder_ratio` | Rasio item *reordered* pada `order_number > 1` | 0,4898 | 0,2158 | 0,00 | 0,5000 | 1,00 |
| Variasi | `n_distinct_products` | Jumlah produk unik yang pernah dibeli | 64,54 | 56,59 | 1,00 | 48,00 | 726,00 |
| Variasi | `distinct_ratio` | Produk unik dibagi total seluruh item dibeli | 0,5678 | 0,2121 | 0,0105 | 0,5714 | 1,00 |
| Waktu | `avg_hour` | Rata-rata jam pemesanan (`0–23`) | 13,59 | 2,11 | 0,00 | 13,57 | 23,00 |
| Waktu | `share_morning` | Porsi pesanan pagi (jam `06–11`) | 0,3119 | 0,2324 | 0,00 | 0,2857 | 1,00 |
| Waktu | `share_afternoon` | Porsi pesanan siang–sore (jam `12–17`) | 0,4852 | 0,2337 | 0,00 | 0,5000 | 1,00 |
| Waktu | `share_evening` | Porsi pesanan petang–malam (jam `18–21`) | 0,1537 | 0,1731 | 0,00 | 0,1111 | 1,00 |
| Waktu | `share_night` | Porsi pesanan larut/dini hari (`22–05`) | 0,0492 | 0,1047 | 0,00 | 0,0000 | 1,00 |
| Waktu | `share_dow_0` | Porsi pesanan pada kode hari `0` | 0,1842 | 0,1880 | 0,00 | 0,1500 | 1,00 |
| Waktu | `share_dow_1` | Porsi pesanan pada kode hari `1` | 0,1706 | 0,1632 | 0,00 | 0,1429 | 1,00 |
| Komposisi | `dept_share_1..21` | Porsi item tiap departemen (jumlah 21 fitur $= 1{,}0$) | — | — | 0,00 | — | 1,00 |

### 5.2 Strategi Praproses untuk Clustering
Tabel `user_features` disimpan dalam satuan asli untuk menjaga kemudahan interpretasi bisnis. Sebelum pemodelan jarak Euclidean dilakukan di tahap *clustering*:
1. Tiga fitur berdistribusi sangat miring (`n_orders`, `avg_basket`, `n_distinct_products`) ditransformasi menggunakan $\log(1 + x)$ (`F.log1p`) agar pengguna ekstrem tidak mendominasi centroid.
2. Seluruh 37 fitur digabung dengan `VectorAssembler` dan distandardisasi menggunakan `StandardScaler(withMean=True, withStd=True)` sehingga setiap fitur memiliki rata-rata $0$ dan simpangan baku $1$.

---

## 6. Pemodelan Clustering, Pemilihan $k$, dan Stabilitas Model (`04_clustering.ipynb`)

### 6.1 Evaluasi $k = 2 \dots 10$ pada KMeans
Evaluasi dimulai dari $k = 2$ karena koefisien Silhouette membutuhkan jarak ke klaster tetangga terdekat ($b$), yang secara matematis tidak terdefinisi pada $k = 1$ (untuk referensi, total varians awal pada $k = 1$ adalah $(206.209 - 1) \times 37 = 7.629.696$).

![Kurva Elbow dan Skor Silhouette KMeans](output/pemilihan_k.png)

| $k$ | Skor Silhouette | Training Cost (WSSSE) | Ukuran Klaster Terkecil | Distribusi Ukuran Klaster |
|:---:|---:|---:|---:|---|
| **2** | **0,1244** | **7.088.546,5** | **97.867** | `[108.342, 97.867]` |
| 3 | 0,0823 | 6.815.066,2 | 44.964 | `[82.580, 78.665, 44.964]` |
| 4 | 0,0705 | 6.644.473,1 | 35.696 | `[69.305, 64.321, 36.887, 35.696]` |
| 5 | 0,0838 | 6.497.948,4 | 8.223 | `[69.052, 68.938, 42.190, 17.806, 8.223]` |
| 6 | 0,0665 | 6.369.420,3 | 7.632 | `[59.853, 57.688, 37.409, 27.978, 15.649, 7.632]` |
| 7 | 0,0394 | 6.260.506,4 | 8.619 | `[51.612, 44.275, 31.498, 30.775, 25.097, 14.333, 8.619]` |
| 8 | 0,0491 | 6.172.398,7 | 7.959 | `[48.845, 38.148, 27.209, 24.659, 23.564, 23.023, 12.802, 7.959]` |
| 9 | 0,0500 | 6.032.557,4 | 2.002 | `[50.706, 43.103, 31.628, 31.591, 23.802, 9.250, 7.410, 6.717, 2.002]` |
| 10 | 0,0429 | 5.918.170,0 | 1.943 | `[42.783, 41.479, 26.370, 25.700, 24.027, 22.037, 8.576, 7.010, 6.284, 1.943]` |

**Alasan Pemilihan $k = 2$:**
- Mencapai **skor Silhouette maksimum (`0,1244`)**, jauh melampaui nilai $k \ge 3$ (`0,0394–0,0838`), sekaligus menghasilkan penurunan WSSSE terbesar (`-541.150` dari baseline $k=1$).
- Menghasilkan proporsi segmen yang sangat seimbang (`47,46%` vs `52,54%`) tanpa adanya klaster sempalan kecil (*outlier cluster*). Catatan metodologis: nilai Silhouette di kisaran `0,12` pada ruang berdimensi tinggi (37 fitur perilaku & proporsi kontinu) merupakan karakteristik wajar karena spektrum perilaku konsumen bersifat kontinu, bukan terpisah ruang hampa.

### 6.2 Perbandingan Lintas Algoritma pada $k = 2$
| Algoritma | $k$ | Silhouette | ARI vs KMeans | Ukuran Klaster | Catatan Evaluasi |
|---|:---:|---:|---:|---|---|
| **KMeans** | 2 | `0,1244` | `1,0000` | `[108.342, 97.867]` | Model utama terpilih; seimbang & konvergen cepat. |
| **BisectingKMeans** | 2 | `0,1244` | **`0,9987`** | `[108.380, 97.829]` | **99,97% identik** dengan KMeans (hanya berbeda pada 66 dari 206.209 pengguna). |
| **GaussianMixture (GMM)** | 2 | `0,3345` | `0,0501` | `[154.514, 51.695]` | Memisahkan kepadatan berdasarkan kovarians penuh (memisahkan pengguna dengan varians/sparsitas departemen ekstrem). |

Kesepakatan hampir sempurna antara **KMeans** dan **BisectingKMeans** (`ARI = 0,9987`) membuktikan bahwa pembelahan dua segmen perilaku utama bersifat sangat kokoh (*robust*), sehingga prediksi **KMeans ($k = 2$)** disimpan ke `/instacart/output/user_clusters` sebagai label segmen final.

---

## 7. Interpretasi Segmen, Uji Hipotesis (H1–H4), dan Visualisasi (`05_interpretasi_hipotesis.ipynb`)

### 7.1 Profil Lengkap Kedua Segmen Pelanggan

| Metrik / Fitur | Cluster 0: *Pelanggan Rutin & Loyal Produk Segar* | Cluster 1: *Pelanggan Jarang & Eksploratif* | Perbandingan Praktis |
|---|---:|---:|---|
| **Ukuran Segmen** | **97.867 (`47,46%`)** | **108.342 (`52,54%`)** | Populasi terbagi seimbang |
| `n_orders` (jumlah pesanan) | **25,70** | **6,46** | Cluster 0 memesan **3,98× lebih sering** |
| `avg_days_between` (hari) | **10,72** | **19,26** | Jeda Cluster 1 **+8,54 hari lebih lama** |
| `share_gap_30` (porsi jeda $\ge 30$ hari) | **7,11%** | **37,07%** | Cluster 1 **5,21× lebih sering** jeda sebulan+ |
| `avg_basket` (item/pesanan) | **11,28** | **8,75** | Keranjang Cluster 0 **+2,53 item lebih besar** |
| `reorder_ratio` (pembelian ulang) | **63,32%** | **36,03%** | Loyalitas ulang Cluster 0 **+27,29 poin %** |
| `n_distinct_products` (produk unik) | **95,07** | **36,96** | Kumulatif produk unik Cluster 0 **2,57×** |
| `distinct_ratio` (unik / total item) | **0,4086** | **0,7115** | Cluster 1 jauh lebih eksploratif / jarang *repeat* |
| `share_morning` (jam 06–11) | **34,69%** | **28,04%** | Cluster 0 **+6,65 poin %** lebih aktif pagi hari |
| `dept_share_4` (*produce*) | **30,29%** | **25,74%** | Cluster 0 unggul **+4,55 poin %** sayur & buah segar |
| `dept_share_16` (*dairy eggs*) | **16,86%** | **14,52%** | Cluster 0 unggul **+2,34 poin %** susu & telur |
| `dept_share_13` (*pantry*) | **5,30%** | **6,76%** | Cluster 1 unggul **1,28×** bahan dapur simpanan |
| `dept_share_1` (*frozen*) | **6,61%** | **7,59%** | Cluster 1 unggul **1,15×** makanan beku |
| `dept_share_17` (*household*) | **2,10%** | **3,68%** | Cluster 1 unggul **1,76×** kebutuhan rumah tangga |

> **Temuan Menarik terhadap Ekspektasi Awal:** Pelanggan rutin di Instacart (**Cluster 0**) tidak hanya berbelanja dengan jeda lebih pendek (`10,72` hari) dan rasio pembelian ulang jauh lebih tinggi (`63,32%`), tetapi juga memiliki **keranjang rata-rata lebih besar (`11,28` vs `8,75` item)** dibanding pelanggan jarang (**Cluster 1**). Hal ini menunjukkan bahwa pengguna yang sudah mengadopsi Instacart sebagai kebiasaan rutin cenderung memindahkan belanja kebutuhan segar mingguan mereka secara penuh ke platform, sedangkan pengguna jarang hanya membeli beberapa item pelengkap/tahan lama secara sporadis.

![Visualisasi PCA 2D Segmen Pelanggan](output/pca_scatter.png)

![Radar Profil Relatif Antar Segmen](output/radar_profil.png)

Proyeksi **PCA 2D** (`PC1 = 10,58%`, `PC2 = 7,72%`, total varians terjelaskan `18,30%` dari 37 dimensi) dan **Radar Profil** memperlihatkan pemisahan kontras sepanjang sumbu frekuensi–loyalitas–produk segar (Cluster 0) melawan jeda panjang–eksplorasi (Cluster 1).

---

### 7.2 Fitur Pembeda Utama dengan Random Forest Classifier
Model `RandomForestClassifier` (`numTrees = 50`, `maxDepth = 8`) mampu memprediksi ulang label klaster dengan **akurasi `95,41%`**. Sepuluh fitur dengan `featureImportances` tertinggi adalah:

![Top-10 Feature Importances Random Forest](output/rf_importance.png)

| Peringkat | Fitur | Importance | Kontribusi Kumulatif |
|:---:|---|---:|---:|
| 1 | `distinct_ratio` | `0,2641` | 26,41% |
| 2 | `n_orders` | `0,2212` | 48,53% |
| 3 | `share_gap_30` | `0,1260` | 61,14% |
| 4 | `reorder_ratio` | `0,0966` | 70,80% |
| 5 | `avg_days_between` | `0,0939` | 80,19% |
| 6 | `n_distinct_products` | `0,0783` | 88,02% |
| 7 | `std_days_between` | `0,0321` | 91,23% |
| 8 | `share_morning` | `0,0216` | 93,39% |
| 9 | `avg_basket` | `0,0145` | 94,84% |
| 10 | `dept_share_20 (deli)` | `0,0088` | 95,71% |

Enam fitur teratas (variasi rasio unik, frekuensi, jeda 30 hari, rasio *reorder*, jeda rata-rata, dan jumlah produk unik) menyumbang **88,02%** daya pembeda antar segmen.

---

### 7.3 Pengujian Hipotesis Statistik (H1–H4) dan Besar Efek

Karena ukuran sampel sangat besar ($N = 206.209$), hampir setiap perbedaan kecil menghasilkan $p\text{-value} \approx 0$. Oleh sebab itu, pengambilan keputusan dilengkapi dengan ukuran **besar efek (*effect size*)**: **Eta-Squared ($\eta^2$)** untuk ANOVA (kriteria Cohen: $<0{,}01$ sangat kecil, $0{,}01\text{–}0{,}06$ kecil, $0{,}06\text{–}0{,}14$ sedang, $\ge 0{,}14$ besar) dan **Cramér's $V$** untuk Chi-Square.

#### A. Uji Hipotesis H1 — Perbedaan Fitur Perilaku Numerik (`mllib_stat.ANOVATest`)
> *Catatan teknis:* Kelas `ANOVATest` tersedia di Spark MLlib Scala (`org.apache.spark.ml.stat.ANOVATest`) namun tidak diekspos di `pyspark.ml.stat`. Pengujian dieksekusi langsung di JVM klaster melalui modul wrapper `notebooks/mllib_stat.py`.

Dari 37 fitur numerik, **35 fitur menolak $H_0$ ($p < 0{,}05$)** dan hanya 2 fitur yang tidak berbeda signifikan (`dept_share_14 (breakfast)` dengan $p = 0{,}2608$ dan `share_night` dengan $p = 0{,}6344$). Enam fitur mencatat **besar efek kategori Besar ($\eta^2 > 0{,}14$)**:

| Fitur | Statistik $F$ | $p\text{-value}$ | $\eta^2$ | Kategori Efek | Rata-rata C0 | Rata-rata C1 | Rasio Maks/Min | Keputusan |
|---|---:|---:|---:|:---:|---:|---:|---:|:---:|
| `distinct_ratio` | `213.282,19` | `< 0,0001` | **0,5084** | **Besar** | 0,4086 | 0,7115 | 1,74× | **Tolak $H_0$** |
| `reorder_ratio` | `136.609,08` | `< 0,0001` | **0,3985** | **Besar** | 0,6332 | 0,3603 | 1,76× | **Tolak $H_0$** |
| `avg_days_between` | `116.132,32` | `< 0,0001` | **0,3603** | **Besar** | 10,7222 | 19,2628 | 1,80× | **Tolak $H_0$** |
| `n_orders` | `102.809,14` | `< 0,0001` | **0,3327** | **Besar** | 25,6979 | 6,4601 | 3,98× | **Tolak $H_0$** |
| `share_gap_30` | `94.419,50` | `< 0,0001` | **0,3141** | **Besar** | 0,0711 | 0,3707 | 5,21× | **Tolak $H_0$** |
| `n_distinct_products` | `73.565,39` | `< 0,0001` | **0,2629** | **Besar** | 95,0694 | 36,9552 | 2,57× | **Tolak $H_0$** |
| `std_days_between` | `10.361,68` | `< 0,0001` | 0,0478 | Kecil | 6,5354 | 8,1766 | 1,25× | **Tolak $H_0$** |
| `avg_basket` | `10.001,04` | `< 0,0001` | 0,0463 | Kecil | 11,2785 | 8,7530 | 1,29× | **Tolak $H_0$** |
| `share_morning` | `4.292,72` | `< 0,0001` | 0,0204 | Kecil | 0,3469 | 0,2804 | 1,24× | **Tolak $H_0$** |

**Kesimpulan H1:** **Diterima ($H_0$ ditolak).** Terbentuk dua segmen perilaku yang terpisah secara kuat baik secara statistik maupun praktis pada dimensi loyalitas, frekuensi, dan ritme jeda belanja.

---

#### B. Uji Hipotesis H2 — Komposisi Departemen Produk Segar vs Simpanan

![Perbandingan Porsi Top-8 Departemen per Segmen](output/bar_dept_share.png)

| Departemen | Rata-rata C0 (Rutin) | Rata-rata C1 (Jarang) | Selisih Poin % | Rasio Maks/Min | Statistik $F$ | $p\text{-value}$ | $\eta^2$ | Keputusan |
|---|---:|---:|---:|---:|---:|---:|---:|:---:|
| `dept_share_4 (produce)` | **30,29%** | 25,74% | +4,55% (C0) | 1,18× | `3.216,75` | `< 0,0001` | 0,0154 | **Tolak $H_0$** |
| `dept_share_17 (household)` | 2,10% | **3,68%** | +1,59% (C1) | 1,76× | `3.145,88` | `< 0,0001` | 0,0150 | **Tolak $H_0$** |
| `dept_share_13 (pantry)` | 5,30% | **6,76%** | +1,46% (C1) | 1,28× | `3.049,16` | `< 0,0001` | 0,0146 | **Tolak $H_0$** |
| `dept_share_16 (dairy eggs)` | **16,86%** | 14,52% | +2,34% (C0) | 1,16× | `2.472,34` | `< 0,0001` | 0,0118 | **Tolak $H_0$** |
| `dept_share_11 (personal care)` | 1,26% | **2,10%** | +0,84% (C1) | 1,67× | `2.171,27` | `< 0,0001` | 0,0104 | **Tolak $H_0$** |
| `dept_share_15 (canned goods)` | 2,93% | **3,49%** | +0,56% (C1) | 1,19× | `878,66` | `< 0,0001` | 0,0042 | **Tolak $H_0$** |
| `dept_share_1 (frozen)` | 6,61% | **7,59%** | +0,97% (C1) | 1,15× | `722,75` | `< 0,0001` | 0,0035 | **Tolak $H_0$** |

**Kesimpulan H2:** **Diterima ($H_0$ ditolak).** Segmen dengan rasio pembelian ulang tinggi (**Cluster 0**) secara konsisten memiliki porsi lebih besar pada produk segar (`produce` + `dairy eggs` mencapai **47,15%** isi keranjang dibanding **40,26%** pada Cluster 1), sedangkan **Cluster 1** memiliki porsi lebih besar pada kategori tahan lama (`pantry`, `frozen`, `household`, `canned goods`, `personal care`).

---

#### C. Uji Hipotesis H3 — Keterkaitan Waktu Belanja dengan Segmen (`ChiSquareTest`)

| Fitur Diskret yang Diuji | Statistik $\chi^2$ | df | $p\text{-value}$ | Cramér's $V$ | Keputusan |
|---|---:|:---:|---:|---:|:---:|
| Blok jam dominan per pengguna (`morning`, `afternoon`, `evening`, `night`) | `1.320,72` | 3 | `< 0,0001` | `0,0800` | **Tolak $H_0$** |
| Dominasi belanja 2 hari tersibuk (`share_dow_0 + share_dow_1 >= 40%`) | `226,96` | 1 | `< 0,0001` | `0,0332` | **Tolak $H_0$** |

- **Distribusi blok waktu dominan:** Pengguna yang dominan berbelanja pagi (`morning`) mencapai **35,63% di Cluster 0** dibanding **30,91% di Cluster 1**, sebaliknya pengguna dominan petang (`evening`) lebih tinggi di Cluster 1 (**8,72%** vs **5,15%**).
- **Kesimpulan H3:** **Diterima ($H_0$ ditolak) dengan besar efek kecil.** Waktu belanja berkaitan signifikan dengan segmen terutama pada preferensi belanja pagi hari oleh pelanggan rutin (`Cramér's V = 0,0800`), sementara perbedaan proporsi akhir pekan (`dow 0+1`: `35,88%` vs `35,12%`) sangat kecil secara praktis.

---

#### D. Uji Hipotesis H4 — Aturan Asosiasi Keranjang per Segmen (`FPGrowth` Level Aisle)

Penambangan pola keranjang dilakukan secara terpisah pada tiap klaster di level `aisle` (`134` item unik, menggunakan representasi `aisle_id` integer dan `minSupport = 0,03`, `minConfidence = 0,20`):

| Cluster | Jumlah Pesanan (`prior`) | Jumlah Aturan Terbentuk | Rata-rata Confidence | Rata-rata Lift | Lift Maksimum |
|:---:|---:|---:|---:|---:|---:|
| **Cluster 0 (Rutin)** | `2.514.972` | **793** | **0,5356** | 1,4269 | 2,1674 |
| **Cluster 1 (Jarang)** | `699.902` | **228** | 0,4943 | **1,5571** | **2,3442** |

**5 Aturan Asosiasi Teratas (urut *Lift*) — Cluster 0 (*Pelanggan Rutin*):**
| Antecedent (Jika Membeli) | Consequent (Maka Membeli) | Support | Confidence | Lift |
|---|---|---:|---:|---:|
| `packaged vegetables fruits, fresh vegetables, fresh fruits` | `fresh herbs` | 0,0433 | 21,20% | **2,1674** |
| `packaged vegetables fruits, fresh vegetables` | `fresh herbs` | 0,0507 | 20,14% | **2,0595** |
| `fresh dips tapenades` | `chips pretzels` | 0,0366 | 35,67% | **2,0569** |
| `lunch meat, fresh vegetables` | `packaged cheese` | 0,0309 | 47,66% | **1,9848** |
| `fresh herbs, packaged vegetables fruits, fresh fruits` | `fresh vegetables` | 0,0433 | **91,42%** | **1,9692** |

**5 Aturan Asosiasi Teratas (urut *Lift*) — Cluster 1 (*Pelanggan Jarang*):**
| Antecedent (Jika Membeli) | Consequent (Maka Membeli) | Support | Confidence | Lift |
|---|---|---:|---:|---:|
| `fresh herbs, packaged vegetables fruits` | `fresh vegetables` | 0,0330 | 87,10% | **2,3442** |
| `fresh herbs, fresh fruits` | `fresh vegetables` | 0,0441 | 86,08% | **2,3168** |
| `fresh herbs` | `fresh vegetables` | 0,0631 | 81,21% | **2,1857** |
| `canned jarred vegetables, fresh fruits` | `fresh vegetables` | 0,0317 | 80,27% | **2,1605** |
| `soy lactosefree, fresh vegetables, fresh fruits` | `packaged vegetables fruits` | 0,0301 | 61,09% | **2,1262** |

**Kesimpulan H4:** **Terbukti sebagian dengan nuansa menarik.** Struktur aturan asosiasi kedua segmen berbeda nyata:
1. **Cluster 0** memiliki variasi kombinasi rutin yang jauh lebih kaya (**793 aturan**, `3,48×` lebih banyak dari Cluster 1) dan **rata-rata *confidence* lebih tinggi (`53,56%` vs `49,43%`)**, mencakup ekosistem belanja lengkap harian/bekal (*lunch meat + packaged cheese*, *chips pretzels + fresh dips*, hingga sayur & bumbu segar dengan *confidence* mencapai **91,42%**).
2. Sebaliknya, **Cluster 1** menghasilkan lebih sedikit aturan (**228 aturan**, termasuk kemunculan `canned jarred vegetables` & `frozen produce` di 10 besar), namun memiliki *average lift* sedikit lebih tinggi (`1,5571` vs `1,4269`) karena *baseline probability* pembelian sayur segar di Cluster 1 lebih rendah sehingga ketika seseorang membeli bumbu masak (`fresh herbs`), lonjakan probabilitas bersyaratnya terhadap `fresh vegetables` menghasilkan rasio *lift* yang lebih tajam.

---

## 8. Rekomendasi Strategi Bisnis per Segmen

| Segmen | Karakteristik Utama | Rekomendasi Aksi Bisnis Konkret |
|---|---|---|
| **Cluster 0 — *Pelanggan Rutin & Loyal Produk Segar*** (`47,46%` pengguna, menyumbang `78,2%` total volume pesanan!) | Belanja tiap ~11 hari, *reorder* 63,3%, keranjang 11,3 item, dominan produk segar & aktif pagi hari. | **1. Fitur Langganan Mingguan Otomatis (*Auto-Replenish*):** Tawarkan paket langganan terjadwal (khususnya slot pengantaran pagi) untuk item susu, telur, buah, dan sayur segar yang rutin dibeli ulang.<br/>**2. *Cross-Selling* Komplementer di Halaman *Checkout*:** Gunakan aturan FPGrowth segmen ini untuk menawarkan pasangan bernilai tambah (mis. merekomendasikan *fresh herbs* saat membeli sayur/buah, *fresh dips* saat membeli *chips pretzels*, atau *packaged cheese* bersama *lunch meat*). |
| **Cluster 1 — *Pelanggan Jarang & Eksploratif*** (`52,54%` pengguna, rawan *churn* dengan 37,1% jeda $\ge 30$ hari) | Baru memesan ~6,5 kali, jeda ~19 hari, *reorder* rendah (36,0%), porsi relatif *pantry/frozen/household* lebih besar. | **1. Kampanye Reaktivasi Tepat Waktu (Hari ke-14 s.d. ke-21):** Kirimkan notifikasi & insentif *voucher* gratis ongkir / diskon ambang keranjang pada hari ke-14 pasca-pesanan sebelum pengguna terlewat masuk ke fase dorman $\ge 30$ hari.<br/>**2. Paket *Bundling* Stok Dapur & Antarmuka "Beli Lagi Cepat":** Sediakan bundel hemat kategori *pantry*, *canned goods*, *frozen*, dan *household* beserta tombol *1-Click Reorder* produk favorit sebelumnya untuk meningkatkan kebiasaan beli ulang. |

---

## 9. Eksperimen Kinerja dan Evaluasi Aspek Big Data (`06_eksperimen_kinerja.ipynb`)

Eksperimen CSV dan Parquet pada §9.1 memakai satu Spark Worker dengan alokasi 2 core dan executor `1200m`. Eksperimen partisi dan cache pada §9.2–9.3 memakai satu Spark Worker dengan alokasi 8 core dan executor `2400m`. Setiap skenario diulang dua kali.

### 9.1 Eksperimen 1 — Format Penyimpanan CSV Mentah vs Parquet Terkurasi

Spark menghitung jumlah item dan proporsi pembelian ulang per `department_id` pada **32.434.489 baris** transaksi `prior`. Kedua jalur menghasilkan jumlah item dan proporsi pembelian ulang yang sama pada **21 departemen**. Benchmark memakai 64 partisi shuffle dan AQE aktif. Setiap jalur dipanaskan sekali setelah executor siap. Pengukuran dilakukan dalam urutan CSV–Parquet, lalu Parquet–CSV, dengan cache Spark dibersihkan sebelum setiap kueri. Waktu pemanasan dan penantian executor berada di luar pengukuran.

| Skenario | Run 1 (detik) | Run 2 (detik) | Median (detik) | Min (detik) | Ukuran zona HDFS | Speedup median |
|---|---:|---:|---:|---:|---:|---:|
| **CSV mentah** (baca tiga tabel, join, dan agregasi) | 23,86 | 23,59 | 23,72 | 23,59 | 680,32 MiB (`/raw`) | 1,00× |
| **Parquet terkurasi** (baca partisi `prior` dan agregasi) | 1,26 | 0,97 | **1,12** | 0,97 | 704,10 MiB (`/curated`) | **21,23×** |

Pada konfigurasi ini, median jalur agregasi Parquet adalah **1,12 detik** dan median jalur CSV adalah **23,72 detik**. Rasio **21,23×** dihitung dari median sebelum pembulatan. Perbandingan ini mencakup manfaat membaca kolom yang diperlukan dan memakai hasil join yang sudah disiapkan pada tahap kurasi. Zona curated lebih besar karena menyimpan hasil gabungan untuk partisi `prior` dan `train`. Ukuran pada tabel mencakup seluruh zona masing-masing. [Data benchmark](output/eksperimen_kinerja.csv)

---

### 9.2 Eksperimen 2 — Pengaruh `spark.sql.shuffle.partitions` (`AQE = false`)
Workload: agregasi fitur perilaku 32,4 juta baris per `user_id` (`206.209` grup) menggunakan *benchmark sink* `noop` dengan Adaptive Query Execution dinonaktifkan.

| `spark.sql.shuffle.partitions` | Run 1 (detik) | Run 2 (detik) | Median (detik) | Min (detik) | Analisis Perilaku Terdistribusi |
|:---:|---:|---:|---:|---:|---|
| `8` (1× *cores*) | 15,42 | 12,73 | 14,08 | 12,73 | Partisi terlalu besar per *task*, memicu tekanan memori agregasi & *GC pause*. |
| **`32` (4× *cores*)** | **11,44** | **11,37** | **11,41** | **11,37** | **Titik paling optimal** — ukuran per partisi pas di memori & beban 8 *core* merata. |
| `64` (8× *cores*, default klaster) | 12,26 | 11,98 | 12,12 | 11,98 | Sedikit di atas titik optimum namun masih sangat stabil. |
| `200` (default bawaan Spark) | 14,12 | 13,73 | 13,93 | 13,73 | Terlalu banyak partisi kecil; *overhead* penjadwalan 200 *task* & I/O *shuffle* memperlambat eksekusi. |

**Analisis:** Hasil membentuk **kurva huruf-U klasik** dalam komputasi terdistribusi, mengonfirmasi aturan praktis Spark bahwa jumlah partisi *shuffle* terbaik berada pada kisaran **2–4 kali jumlah *core* aktif** (`32` partisi untuk 8 *core*).

---

### 9.3 Eksperimen 3 — Caching pada Algoritma MLlib Iteratif (9× Fit KMeans, $k = 2 \dots 10$)

| Skenario | Run 1 (detik) | Run 2 (detik) | Median (detik) | Min (detik) | Speedup |
|---|---:|---:|---:|---:|:---:|
| **Tanpa `X.cache()`** | 38,12 | 27,94 | 33,03 | 27,94 | 1,00× |
| **Dengan `X.cache()`** *(termasuk waktu materialisasi)* | 31,97 | 30,56 | **31,27** | 30,56 | **1,06×** (Run 1 lebih cepat **6,15 detik / 1,19×**) |

**Analisis:** Pada eksekusi pertama (*cold cache*), `X.cache()` memangkas waktu dari `38,12 detik` menjadi `31,97 detik`. Selisih pada eksekusi kedua menjadi tipis karena tabel `user_features` sudah berukuran ringkas (~206 ribu baris Parquet kolumnar lokal) sehingga *OS page cache* ikut mempercepat pembacaan ulang dari disk, sementara biaya dominan KMeans berada pada komputasi jarak vektor 37 dimensi di setiap iterasi EM/Lloyd.

---

### 9.4 Bukti Eksekusi Terdistribusi (Spark UI) & Pembelajaran Mitigasi Memori

> **Dokumentasi Spark UI (`http://<IP-VM>:4040`):**
> *(Lampirkan tangkapan layar DAG Visualization & Stage Summary untuk job join 32,4 juta baris dari Spark App UI pada bagian ini saat pengumpulan akhir.)*

**Pembelajaran Rekayasa Nyata Selama Pengerjaan (Mitigasi Risiko pada VM 7,4 GB):**
1. **Manajemen Siklus Hidup JVM Driver di Jupyter:** Memanggil `spark.stop()` melepaskan slot *executor* di Spark Worker, tetapi proses JVM Py4J di sisi *driver* tetap memakan RAM (~0,9–1,0 GB per notebook) hingga kernel dimatikan. Membiarkan 4 kernel aktif sekaligus menyisakan `< 1,5 GB` RAM bagi *executor* dan memicu *Linux OOM Killer* (`exit code 137`). Mematikan kernel notebook yang sudah selesai langsung membebaskan ~3 GB RAM.
2. **Optimasi Memori `FPGrowth` pada 32,4 Juta Item:** Menjalankan `FPGrowth` langsung pada kolom teks (`aisle`) dengan `minSupport = 0,01` memicu ledakan kombinatorial *FP-Tree*. Penerapan `broadcast join` per klaster sebelum agregasi keranjang, penggantian tipe item menjadi integer 4-byte (`aisle_id`), `StorageLevel.MEMORY_AND_DISK`, serta penyesuaian `minSupport = 0,03` sesuai mitigasi Brief §11 berhasil menuntaskan penambangan aturan asosiasi seluruh segmen dalam hitungan detik dengan konsumsi memori rendah.

---

## 10. Kesimpulan

1. **Representasi Fitur Perilaku:** Dari 32,43 juta baris transaksi `prior`, berhasil direkayasa **37 fitur numerik per pengguna** yang menangkap frekuensi, ritme jeda, kecenderungan dorman ($\ge 30$ hari), ukuran keranjang, loyalitas *reorder*, keragaman produk, preferensi waktu, dan proporsi 21 departemen.
2. **Jumlah & Karakter Segmen Optimal:** Pelanggan Instacart paling optimal dan stabil (`ARI = 0,9987` antara KMeans dan BisectingKMeans) terbagi menjadi **2 segmen utama**: **Cluster 0 (*Pelanggan Rutin & Loyal Produk Segar*, `47,46%` pengguna namun menyumbang `78,2%` pesanan)** dan **Cluster 1 (*Pelanggan Jarang & Eksploratif*, `52,54%` pengguna)**.
3. **Signifikansi Statistik & Besar Efek:** Enam fitur perilaku utama memiliki besar efek kategori **Besar** ($\eta^2 = 0{,}2629 \text{ s.d. } 0{,}5084$, $p < 0{,}0001$), komposisi produk segar vs produk tahan lama berbeda konsisten sesuai hipotesis H2, dan preferensi belanja pagi hari berbeda signifikan pada uji Chi-Square H3.
4. **Pola Keranjang & Nilai Bisnis:** Pelanggan rutin memiliki `3,48×` lebih banyak aturan asosiasi yang kuat (*confidence* hingga `91,42%` di sekitar bahan segar dan makanan harian) yang ideal untuk fitur *auto-replenish* & *cross-selling*, sedangkan pelanggan jarang membutuhkan intervensi reaktivasi pada hari ke-14 hingga ke-21 serta paket *bundling* produk simpanan.
5. **Efektivitas Pipeline Big Data:** Arsitektur *Data Lakehouse* sederhana berbasis HDFS + Parquet + Spark berhasil mempercepat beban kerja analitik 32,4 juta baris dengan rasio waktu median **21,23×** dan menunjukkan pentingnya penalaan partisi *shuffle* (`32` partisi) serta disiplin manajemen memori terdistribusi.
