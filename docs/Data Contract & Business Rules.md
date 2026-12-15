# Data Contract & Business Rules: Cross-Border Payment Reconciliation

Dokumen ini adalah kontrak resmi (*Single Source of Truth*) yang mengatur skema data, aturan validasi, penanganan anomali teknis di hulu (PySpark), dan logika rekonsiliasi bisnis di hilir (dbt).

---

## 1. Skema Sumber Data (Data Contracts)

### A. Skema Jalur Cepat: Webhook JSON (`raw_webhooks`)
Log peristiwa *webhook* yang diterima secara *micro-batch* dari gateway pembayaran.

| Path JSON | Tipe Data | Wajib (Not Null) | Keterangan & Batasan |
| :--- | :--- | :---: | :--- |
| `event_id` | String | Ya | Kunci unik pengiriman log (`evt_<alphanumeric>`). |
| `timestamp` | Timestamp (ISO8601) | Ya | Waktu penerimaan log di sistem internal (`UTC`). |
| `log_level` | String | Ya | Nilai: `INFO`, `WARN`, `ERROR`. |
| `environment` | String | Ya | Nilai: `production`, `sandbox`. |
| `event.category` | String | Ya | Kategori peristiwa (misal: `payment`). |
| `event.action` | String | Ya | Aksi peristiwa (misal: `payment_status_updated`). |
| `event.status` | String | Ya | Status transaksi: `pending`, `success`, `failed`, `cancelled`. |
| `transaction.transaction_id` | String | Ya | Kunci unik bisnis transaksi (`trx_<alphanumeric>`). Digunakan untuk deduplikasi state dan rekonsiliasi. |
| `transaction.reference_id` | String | Ya | Nomor referensi pesanan/invoice dari merchant. |
| `transaction.gateway_name` | String | Ya | Nama gateway penyedia layanan (misal: `midtrans`, `stripe`). |
| `transaction.payment_method` | String | Ya | Metode bayar: `credit_card`, `qris`, `bank_transfer`, `e_wallet`. |
| `transaction.amount` | Decimal(18, 2) | Ya | Nilai nominal transaksi asli (harus bernilai positif `> 0`). |
| `transaction.currency` | String (ISO 4217) | Ya | Kode mata uang asal: `USD`, `SGD`, `EUR`, `IDR`. |
| `transaction.attempts` | Array[Struct] | Tidak | Riwayat percobaan pembayaran sebelum mencapai status akhir. |
| `transaction.attempts[].attempt_no` | Integer | Ya | Urutan percobaan (1, 2, ...). |
| `transaction.attempts[].status` | String | Ya | Status percobaan: `failed`, `cancelled`, `success`. |
| `transaction.attempts[].attempt_time` | Timestamp (ISO8601) | Ya | Waktu percobaan dilakukan. |
| `transaction.attempts[].reason` | String | Tidak | Alasan kegagalan (misal: `user_cancelled_3ds`, `insufficient_funds`). |
| `payment_gateway_response.status_code` | String | Ya | Kode respon HTTP gateway (misal: `200`, `400`). |
| `payment_gateway_response.gateway_status` | String | Ya | Status internal gateway (misal: `settlement`, `deny`). |
| `payment_gateway_response.approval_code` | String | Tidak | Kode persetujuan bank acquirer jika menggunakan kartu kredit. |
| `actor.user_id` | String | Ya | ID unik pengguna/pelanggan. |
| `actor.ip_address` | String | Tidak | Alamat IP pengguna. |
| `trace.trace_id` | String | Ya | ID penelusuran terdistribusi untuk observabilitas. |
| `trace.service_name` | String | Ya | Layanan pengirim log (misal: `payment-service`). |

---

### B. Skema Jalur Lambat 1: Bank Settlement CSV (`raw_bank_settlements`)
Laporan mutasi pencairan dana berkala dari bank mitra/acquirer.

| Nama Kolom CSV | Tipe Data Target | Wajib (Not Null) | Keterangan & Batasan |
| :--- | :--- | :---: | :--- |
| `settlement_id` | String | Ya | Primary Key dari pihak bank penerbit mutasi. |
| `transaction_id` | String | Ya | Foreign Key penghubung ke `transaction.transaction_id` internal. |
| `transaction_date` | Date | Ya | Tanggal transaksi terjadi menurut catatan bank. |
| `settlement_date` | Date | Ya | Tanggal uang riil ditransfer/cair ke rekening perusahaan. |
| `gross_amount` | Decimal(18, 2) | Ya | Nilai kotor transaksi setelah dikonversi ke mata uang pencairan. |
| `fee_amount` | Decimal(18, 2) | Ya | Potongan biaya admin/MDR bank mitra (`gross_amount * fee_rate`). |
| `net_settled_amount` | Decimal(18, 2) | Ya | Nilai bersih riil yang masuk ke rekening (`gross_amount - fee_amount`). |
| `settlement_currency` | String (ISO 4217) | Ya | Mata uang pencairan di bank (standar: `IDR`). |
| `applied_fx_rate` | Decimal(12, 4) | Ya | Nilai tukar kurs yang diterapkan bank saat mencairkan dana. |
| `bank_name` | String | Ya | Entitas bank mitra (misal: `BCA`, `MANDIRI`, `CITI`). |

---

### C. Skema Jalur Lambat 2: Kurs Mata Uang Harian CSV (`raw_fx_rates`)
Tabel referensi nilai tukar harian resmi (misal: kurs tengah Bank Indonesia / ECB).

| Nama Kolom CSV | Tipe Data Target | Wajib (Not Null) | Keterangan & Batasan |
| :--- | :--- | :---: | :--- |
| `rate_date` | Date | Ya | Tanggal berlakunya nilai tukar. |
| `base_currency` | String (ISO 4217) | Ya | Mata uang asal (misal: `USD`, `SGD`, `EUR`). |
| `target_currency` | String (ISO 4217) | Ya | Mata uang tujuan konversi (standar: `IDR`). |
| `exchange_rate` | Decimal(12, 4) | Ya | Nilai kurs konversi (1 Unit Base = X Unit Target). |

---

## 2. Aturan Penanganan Anomali Hulu (PySpark / Lapisan Silver)

### A. Karantina Teknis (Dead-Letter Queue / DLQ)
Data yang mengalami kerusakan teknis sistematis **dilarang** masuk ke tabel Silver utama dan wajib dipisahkan ke tabel `silver.quarantine_webhooks` dengan mencatat `rejection_reason`:
1. **Invalid/Malformed Structure (`MALFORMED_JSON`):** Baris yang gagal di-parse sebagai JSON valid (`_corrupt_record IS NOT NULL`).
2. **Missing Business Identity (`MISSING_TRANSACTION_ID`):** Baris dengan `transaction.transaction_id IS NULL` atau bernilai string kosong.
3. **Invalid Monetary Value (`INVALID_AMOUNT` / `ZERO_AMOUNT` / `MINUS_AMOUNT`):**
   * `INVALID_AMOUNT`: Nilai `transaction.amount IS NULL`.
   * `ZERO_AMOUNT`: Nilai `transaction.amount == 0`.
   * `MINUS_AMOUNT`: Nilai `transaction.amount < 0`.
4. **Missing Timestamp (`MISSING_TIMESTAMP`):** Nilai `timestamp IS NULL`.
5. **Invalid Currency (`INVALID_CURRENCY`):** Nilai `transaction.currency IS NULL` atau tidak termasuk dalam daftar mata uang yang didukung (`USD`, `SGD`, `EUR`, `IDR`).
6. **Missing Event Identity (`INVALID_ID`):** Baris dengan `event_id IS NULL` atau bernilai string kosong.

### B. Deduplikasi dan Idempotensi Data
1. **Exact Duplicate Delivery:** Jika terdapat lebih dari satu log dengan `event_id` yang identik, simpan hanya satu baris pertama (`dropDuplicates(['event_id'])`).
2. **State Evolution Resolution:** Jika satu `transaction_id` memiliki beberapa peristiwa pembaruan status (`pending` -> `success`), ambil baris dengan status terbaru berdasarkan:
   $$\text{ROW\_NUMBER() OVER (PARTITION BY transaction\_id ORDER BY timestamp DESC)}$$

---

## 3. Aturan Bisnis Rekonsiliasi Hilir (dbt / Lapisan Gold)

### A. Formula Rekonsiliasi & Ekspektasi Nilai Bersih
Untuk setiap transaksi berstatus `success`, sistem menghitung nilai bersih yang diharapkan (*Expected Net Amount*):

$$\text{Expected Gross IDR} = \text{amount (asli)} \times \text{exchange\_rate (pada tanggal transaksi)}$$

$$\text{Expected Net IDR} = \text{Expected Gross IDR} - \text{Contracted Fee IDR}$$

$$\text{Variance IDR} = |\text{Expected Net IDR} - \text{net\_settled\_amount (Bank)}|$$

$$\text{Variance Percentage} = \frac{\text{Variance IDR}}{\text{Expected Net IDR}} \times 100\%$$

### B. Kebijakan Threshold Rekonsiliasi (Dynamic Tolerance)
* **Transaksi Domestik (`IDR` ke `IDR`):**
  * Ambang batas toleransi pembulatan: **$\le 0.05\%$** atau selisih nominal $\le \text{Rp } 100$.
* **Transaksi Lintas Negara (*Cross-Border* - `USD`/`SGD`/`EUR` ke `IDR`):**
  * Ambang batas toleransi pergeseran kurs harian (*FX Slippage*): **$\le 1.0\%$**.

### C. Klasifikasi Status Rekonsiliasi (Output Klasifikasi dbt)

| Status Rekonsiliasi | Definisi Kondisi Bisnis | Tabel Target di Gold |
| :--- | :--- | :--- |
| **`EXACT_MATCH`** | Transaksi ada di internal & bank, nilai `Variance IDR == 0`. | `fct_reconciliation` |
| **`MATCHED_WITHIN_THRESHOLD`** | Transaksi ada di kedua sisi, `Variance Percentage <= 1.0%`. | `fct_reconciliation` |
| **`AMOUNT_MISMATCH`** | Transaksi ada di kedua sisi, tetapi selisih **melebihi threshold** ($> 1.0\%$). | `fct_discrepancy_audit` |
| **`UNSETTLED_INTERNAL`** | Transaksi internal sukses, belum tercatat di mutasi bank ($< 3$ hari = *Late Arriving*, $> 3$ hari = *Overdue*). | `fct_discrepancy_audit` |
| **`MISSING_IN_INTERNAL`** | Uang masuk di mutasi bank, tetapi `transaction_id` tidak ada di catatan sistem aplikasi (*Ghost Payment*). | `fct_discrepancy_audit` |
| **`STATUS_MISMATCH`** | Internal mencatat `failed`/`cancelled`, tetapi bank mencairkan dana (*Zombie Payment*). | `fct_discrepancy_audit` |

---

## 4. Kontrak Skema Output Lapisan Gold & Pengujian TDD Hilir (dbt)

Bagian ini mengunci struktur kolom, tipe data presisi, aturan *nullability*, dan gerbang pengujian otomatis (*Downstream TDD*) untuk seluruh aset yang dihasilkan oleh `dbt_recon` di Unity Catalog (`workspace.payment_recon`).

### A. Model Perantara Konversi Kurs (`int_fx_converted` — View)
Menggabungkan `stg_webhooks` dengan `fx_rates` untuk menstandarkan nominal transaksi ke rupiah (`IDR`) sebelum pencocokan dengan mutasi bank.

| Nama Kolom | Tipe Data | Wajib (Not Null) | Keterangan & Aturan Validasi |
| :--- | :--- | :---: | :--- |
| `transaction_id` | String | Ya | Kunci unik transaksi (`unique`, `not_null`). |
| `event_id` | String | Ya | Kunci unik peristiwa webhook terbaru (`unique`, `not_null`). |
| `user_id` | String | Ya | Identitas pelanggan. |
| `reference_id` | String | Ya | Referensi pesanan/invoice merchant. |
| `gateway_name` | String | Ya | Penyedia layanan pembayaran. |
| `payment_method` | String | Ya | Metode pembayaran (`credit_card`, `qris`, `bank_transfer`, `e_wallet`). |
| `event_status` | String | Ya | Status transaksi internal (`pending`, `success`, `failed`, `cancelled`). |
| `event_timestamp` | Timestamp | Ya | Waktu peristiwa webhook (`UTC`). |
| `event_date` | Date | Ya | Tanggal transaksi untuk pencocokan kurs harian. |
| `source_currency` | String | Ya | Kode mata uang asal (`IDR`, `USD`, `SGD`, `EUR`). |
| `original_amount` | Decimal(18, 2) | Ya | Nominal transaksi asli dalam mata uang asal (`> 0`). |
| `applied_reference_fx_rate` | Decimal(12, 4) | Ya | Kurs acuan harian ke `IDR` (wajib bernilai `1.0000` jika `source_currency = 'IDR'`). |
| `expected_gross_idr` | Decimal(18, 2) | Ya | Nilai kotor harapan dalam rupiah (`original_amount * applied_reference_fx_rate`). |
| `contracted_fee_rate` | Decimal(6, 4) | Ya | Tarif potongan biaya admin sesuai kontrak metode pembayaran/gateway. |
| `contracted_fee_idr` | Decimal(18, 2) | Ya | Potongan biaya admin harapan dalam rupiah. |
| `expected_net_idr` | Decimal(18, 2) | Ya | Nilai bersih harapan yang semestinya diterima (`expected_gross_idr - contracted_fee_idr`). |

### B. Snapshot Riwayat Status (`snap_transaction_status` — SCD Type 2 Table)
Merekam seluruh perubahan status transaksi dari `stg_webhooks` menggunakan strategi stempel waktu (`timestamp` strategy pada kolom `event_timestamp`).

| Nama Kolom | Tipe Data | Wajib (Not Null) | Keterangan & Aturan Validasi |
| :--- | :--- | :---: | :--- |
| `transaction_id` | String | Ya | Kunci unik bisnis transaksi yang dilacak perubahannya. |
| `event_id` | String | Ya | Identitas log webhook pemicu perubahan status. |
| `event_status` | String | Ya | Status transaksi pada versi rekaman tersebut. |
| `amount` | Decimal(18, 2) | Ya | Nominal transaksi asli. |
| `currency` | String | Ya | Kode mata uang transaksi. |
| `gateway_name` | String | Ya | Penyedia payment gateway. |
| `payment_method` | String | Ya | Metode pembayaran pelanggan. |
| `event_timestamp` | Timestamp | Ya | Kolom penanda waktu pembaruan status (`updated_at`). |
| `dbt_scd_id` | String | Ya | Kunci unik versi baris otomatis dari dbt (`unique`, `not_null`). |
| `dbt_updated_at` | Timestamp | Ya | Stempel waktu pencatatan snapshot. |
| `dbt_valid_from` | Timestamp | Ya | Waktu mulai berlakunya status transaksi tersebut. |
| `dbt_valid_to` | Timestamp | Tidak | Waktu berakhirnya status (`NULL` menandakan baris status aktif terkini). |

### C. Tabel Fakta Rekonsiliasi Utama (`fct_reconciliation` — Gold Delta Table)
Hasil penggabungan penuh dua arah (*Full Outer Join*) antara `int_fx_converted` dan `stg_bank_settlements` berdasarkan `transaction_id`.

| Nama Kolom | Tipe Data | Wajib (Not Null) | Keterangan & Aturan Validasi |
| :--- | :--- | :---: | :--- |
| `transaction_id` | String | Ya | Kunci utama gabungan (`COALESCE(internal.transaction_id, bank.transaction_id)`, `unique`, `not_null`). |
| `event_id` | String | Tidak | Kunci log internal (`NULL` hanya jika status `MISSING_IN_INTERNAL`). |
| `settlement_id` | String | Tidak | Kunci mutasi bank (`NULL` hanya jika status `UNSETTLED_INTERNAL`). |
| `user_id` | String | Tidak | Identitas pelanggan dari sistem internal. |
| `reference_id` | String | Tidak | Nomor referensi invoice dari sistem internal. |
| `gateway_name` | String | Tidak | Penyedia gateway pembayaran. |
| `payment_method` | String | Tidak | Metode pembayaran pelanggan. |
| `bank_name` | String | Tidak | Nama bank mitra pencairan dana (`BCA`, `MANDIRI`, dll.). |
| `internal_status` | String | Tidak | Status akhir di aplikasi internal (`pending`, `success`, `failed`, `cancelled`). |
| `event_timestamp` | Timestamp | Tidak | Waktu peristiwa internal (`UTC`). |
| `transaction_date` | Date | Tidak | Tanggal transaksi menurut catatan bank. |
| `settlement_date` | Date | Tidak | Tanggal dana riil cair ke rekening perusahaan. |
| `settlement_lag_days` | Integer | Tidak | Selisih hari pencairan (`DATEDIFF(settlement_date, COALESCE(event_date, transaction_date))`). |
| `source_currency` | String | Tidak | Mata uang transaksi awal (`IDR`, `USD`, `SGD`, `EUR`). |
| `original_amount` | Decimal(18, 2) | Tidak | Nominal awal dalam mata uang sumber. |
| `reference_fx_rate` | Decimal(12, 4) | Tidak | Kurs acuan harian dari tabel referensi `fx_rates`. |
| `bank_applied_fx_rate` | Decimal(12, 4) | Tidak | Kurs aktual yang diterapkan bank mitra saat pencairan. |
| `expected_gross_idr` | Decimal(18, 2) | Tidak | Nilai kotor harapan dalam rupiah. |
| `contracted_fee_idr` | Decimal(18, 2) | Tidak | Potongan biaya admin harapan sesuai kontrak. |
| `expected_net_idr` | Decimal(18, 2) | Tidak | Nilai bersih harapan dalam rupiah. |
| `bank_gross_amount_idr` | Decimal(18, 2) | Tidak | Nilai kotor tercatat di mutasi bank. |
| `bank_fee_amount_idr` | Decimal(18, 2) | Tidak | Potongan biaya MDR/admin aktual di mutasi bank. |
| `bank_net_settled_idr` | Decimal(18, 2) | Tidak | Nilai bersih riil masuk ke rekening perusahaan. |
| `variance_idr` | Decimal(18, 2) | Ya | Selisih absolut rupiah (`ABS(COALESCE(expected_net_idr, 0) - COALESCE(bank_net_settled_idr, 0))`, wajib `>= 0`). |
| `variance_pct` | Decimal(10, 4) | Tidak | Persentase selisih terhadap `expected_net_idr` (`NULL` jika `expected_net_idr` kosong/nol). |
| `applicable_tolerance_pct` | Decimal(6, 4) | Ya | Ambang batas toleransi yang berlaku (`0.0500` untuk domestik `IDR` vs `1.0000` untuk lintas negara). |
| `reconciliation_status` | String | Ya | Wajib salah satu dari 6 nilai: `EXACT_MATCH`, `MATCHED_WITHIN_THRESHOLD`, `AMOUNT_MISMATCH`, `UNSETTLED_INTERNAL`, `MISSING_IN_INTERNAL`, `STATUS_MISMATCH`. |
| `is_discrepancy` | Boolean | Ya | Penanda anomali (`TRUE` jika status bukan `EXACT_MATCH` dan bukan `MATCHED_WITHIN_THRESHOLD`). |
| `reconciled_at` | Timestamp | Ya | Waktu eksekusi pemrosesan dbt. |

### D. Tabel Khusus Audit Selisih (`fct_discrepancy_audit` — Gold Delta Table)
Menyaring baris dari `fct_reconciliation` yang memiliki `is_discrepancy = TRUE` untuk investigasi operasional tim keuangan.

| Nama Kolom | Tipe Data | Wajib (Not Null) | Keterangan & Aturan Validasi |
| :--- | :--- | :---: | :--- |
| `transaction_id` | String | Ya | Kunci unik transaksi bermasalah (`unique`, `not_null`). |
| `event_id` | String | Tidak | Kunci log webhook internal (jika tersedia). |
| `settlement_id` | String | Tidak | Kunci mutasi bank (jika tersedia). |
| `gateway_name` | String | Tidak | Penyedia gateway pembayaran. |
| `bank_name` | String | Tidak | Bank mitra pencairan dana. |
| `reconciliation_status` | String | Ya | Wajib salah satu dari 4 status bermasalah: `AMOUNT_MISMATCH`, `UNSETTLED_INTERNAL`, `MISSING_IN_INTERNAL`, `STATUS_MISMATCH`. |
| `discrepancy_severity` | String | Ya | Tingkat prioritas audit: `CRITICAL` (`STATUS_MISMATCH`, `MISSING_IN_INTERNAL`), `HIGH` (`AMOUNT_MISMATCH`), `MEDIUM` (`UNSETTLED_INTERNAL` $> 3$ hari), `LOW` (`UNSETTLED_INTERNAL` $\le 3$ hari). |
| `aging_bucket` | String | Ya | Klasifikasi umur keterlambatan: `0-3_DAYS_LATE_ARRIVING`, `OVER_3_DAYS_OVERDUE`, `SETTLED_WITH_ANOMALY`, `UNTRACKED_IN_INTERNAL`. |
| `days_outstanding` | Integer | Ya | Jumlah hari keterlambatan atau umur transaksi sejak tanggal kejadian (`>= 0`). |
| `expected_net_idr` | Decimal(18, 2) | Tidak | Nilai bersih harapan menurut sistem internal. |
| `bank_net_settled_idr` | Decimal(18, 2) | Tidak | Nilai bersih tercatat di mutasi bank. |
| `variance_idr` | Decimal(18, 2) | Ya | Selisih nominal rupiah yang wajib diaudit (`>= 0`). |
| `variance_pct` | Decimal(10, 4) | Tidak | Persentase selisih terhadap ekspektasi. |
| `audit_action_hint` | String | Ya | Panduan tindakan investigasi bagi tim keuangan. |
| `reconciled_at` | Timestamp | Ya | Waktu eksekusi audit dbt. |

### E. Gerbang Pengujian Kontrak TDD Hilir (`_marts_schema.yml` & `dbt_recon/tests/`)
Sebelum model *Marts* dianggap selesai, seluruh kontrak uji berikut wajib lulus pada eksekusi `dbt build`:
1. **Uji Skema Generik (`_marts_schema.yml`):**
   * `unique` dan `not_null` pada `transaction_id` di `fct_reconciliation` serta `fct_discrepancy_audit`.
   * `accepted_values` pada `reconciliation_status` di `fct_reconciliation` (6 status resmi) dan di `fct_discrepancy_audit` (4 status bermasalah).
   * `accepted_values` pada `discrepancy_severity` (`CRITICAL`, `HIGH`, `MEDIUM`, `LOW`) dan `aging_bucket`.
   * `not_null` pada `variance_idr`, `is_discrepancy`, dan `reconciled_at`.
2. **Uji Tunggal SQL Kustom (`dbt_recon/tests/`):**
   * `assert_non_negative_variance.sql`: Memastikan tidak ada baris pada `fct_reconciliation` yang memiliki `variance_idr < 0`.
   * `assert_discrepancy_audit_completeness.sql`: Memastikan setiap baris pada `fct_reconciliation` dengan `is_discrepancy = TRUE` tercatat tepat satu kali di `fct_discrepancy_audit` tanpa kebocoran status cocok (`EXACT_MATCH` / `MATCHED_WITHIN_THRESHOLD`).
