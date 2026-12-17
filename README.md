# SIAKAD Terdistribusi

Aplikasi web Sistem Informasi Akademik berbasis database terdistribusi: **3 shard PostgreSQL** (Docker Compose), **hash sharding** pada NIM, **replikasi** tabel mata kuliah, query **scatter-gather** dan agregasi lintas shard, serta transaksi lintas shard dengan **Two-Phase Commit (2PC)** beserta recovery otomatis.

Proyek akhir mata kuliah Sistem Basis Data Terdistribusi. Pola 2PC dan konsep praktikum diadaptasi dari Buku Petunjuk Praktikum DDBMS.

## Arsitektur

```
Browser --> Express API (router shard + scatter-gather + koordinator 2PC + recovery)
                |-- shard1 (PostgreSQL :5433)
                |-- shard2 (PostgreSQL :5434)
                |-- shard3 (PostgreSQL :5435)
```

## Struktur proyek

```
siakad-ddbms/
  docker-compose.yml   3 shard PostgreSQL (max_prepared_transactions=50)
  init.sql             skema tabel, dijalankan otomatis di tiap shard
  server.js            API Express: router, scatter-gather, 2PC, recovery
  seed.js              mengisi 100 mahasiswa
  seed-mk.js           mengisi 5 mata kuliah (ditulis ke semua shard lewat 2PC)
  public/index.html    halaman web
  package.json
```

## Prasyarat

- Docker Desktop (status *Engine running*) dan Docker Compose
- Node.js 18 atau lebih baru
- PowerShell (perintah di bawah memakai sintaks PowerShell)

## Cara menjalankan

Buka dua terminal di folder proyek.

**Terminal 1**

```powershell
npm install
docker compose up -d
docker compose ps                 # ketiga shard harus berstatus Up
$env:SHARD_COUNT=3; node server.js
```

Tunggu sampai tercetak `Server jalan di http://localhost:3000 (3 shard)`.

**Terminal 2**

```powershell
node seed.js
node seed-mk.js
curl.exe localhost:3000/total-saldo     # total harus 100000000
```

Buka `http://localhost:3000` untuk halaman web.

Jika `init.sql` diubah atau data ingin dikosongkan: `docker compose down -v`, lalu `docker compose up -d`, dan isi ulang data.

## Desain data

| Tabel | Strategi | Kunci | Alasan |
|---|---|---|---|
| mahasiswa | Hash sharding | md5(nim) mod N | Data terus bertambah, sebaran merata |
| krs | Hash sharding (co-location dengan mahasiswa) | md5(nim) mod N | JOIN krs-mahasiswa-matakuliah selalu lokal; ID memakai UUID agar tidak bertabrakan antar shard |
| matakuliah | Replikasi penuh ke semua shard | - | Kecil, sering di-JOIN, jarang berubah; penulisan atomik dengan 2PC |

## Endpoint

| Jenis | Endpoint | Keterangan |
|---|---|---|
| Satu shard | `GET /mahasiswa/:nim` | Hanya ke shard pemilik NIM |
| Satu shard | `POST /mahasiswa` | Simpan ke shard hasil hash |
| Satu shard | `POST /krs`, `GET /krs/:nim` | Simpan dan baca KRS (JOIN lokal dengan matakuliah) |
| Scatter-gather | `GET /mahasiswa` | Ke semua shard lalu digabung |
| Agregasi lintas shard | `GET /total-saldo` | SUM per shard (map), dijumlahkan di server (reduce) |
| Sebaran data | `GET /stats` | Jumlah mahasiswa per shard |
| Replika | `GET /matakuliah` | Baca replika acak dengan failover |
| 2PC | `POST /matakuliah` | Tulis ke semua shard secara atomik |
| 2PC | `POST /transfer-ukt` | Alihkan saldo UKT; beda shard memakai 2PC, satu shard memakai transaksi lokal |

Contoh transfer (PowerShell):

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:3000/transfer-ukt -ContentType 'application/json' -Body '{"from":"2024007","to":"2024004","amount":250000}'
```

## Penanganan kegagalan 2PC

1. **Prepare**: tiap shard menjalankan `PREPARE TRANSACTION 'txid_nomorShard'` dengan `lock_timeout` 3 detik.
2. **Keputusan**: bila semua siap, txid ditulis ke `coordinator.log` (fsync); bila ada yang gagal, semua dibatalkan.
3. **Commit**: `COMMIT PREPARED` pada setiap shard.
4. **Recovery** (saat server menyala dan tiap 10 detik): txid ada di log berarti `COMMIT PREPARED`, tidak ada berarti `ROLLBACK PREPARED`.

Variabel simulasi kegagalan koordinator:

| Variabel | Fungsi |
|---|---|
| `DELAY_PREPARE` | Jeda (ms) sebelum keputusan dicatat |
| `DELAY_COMMIT` | Jeda (ms) sesudah keputusan dicatat |
| `NO_RECOVERY` | Mematikan recovery otomatis |

Contoh uji recovery (server mati sesudah keputusan commit):

```powershell
# Terminal 1
$env:SHARD_COUNT=3; $env:DELAY_COMMIT=30000; node server.js

# Terminal 2: kirim transfer lintas shard, lalu matikan server setelah 8 detik
$j = Start-Job { Invoke-RestMethod -Method Post -Uri http://localhost:3000/transfer-ukt -ContentType 'application/json' -Body '{"from":"2024007","to":"2024004","amount":250000}' }
Start-Sleep 8; Stop-Process -Name node -Force
docker compose exec shard1 psql -U postgres -d siakad -c 'SELECT gid FROM pg_prepared_xacts;'

# Terminal 1: nyalakan lagi tanpa jeda; muncul "recovery: COMMIT ..."
Remove-Item Env:DELAY_COMMIT; $env:SHARD_COUNT=3; node server.js
```

Gunakan `DELAY_PREPARE` untuk menguji crash sebelum keputusan (hasil: `recovery: ROLLBACK`, saldo tidak berubah).

## Uji kegagalan node dan analisis CAP/PACELC

Matikan satu shard dengan `docker compose stop shard2`, lalu uji endpoint. Hidupkan lagi dengan `docker compose start shard2`.

| Fitur | Saat shard mati | CAP | PACELC |
|---|---|---|---|
| Cari mahasiswa | Gagal bila shard pemilik data mati | CP | PC/EC |
| Scatter-gather, total saldo | Gagal (tidak memberi hasil parsial) | CP | PC/EC |
| Tulis mata kuliah, transfer lintas shard | Ditolak dan dibatalkan di semua shard | CP | PC/EC |
| Baca mata kuliah (failover) | Tetap berhasil dari replika yang hidup | AP | PA/EL |

## Benchmark

Untuk setiap konfigurasi N = 1, 2, 3 (data dihapus dan diisi ulang agar adil):

```powershell
Remove-Item coordinator.log -ErrorAction SilentlyContinue
docker compose down -v
docker compose up -d
$env:SHARD_COUNT=N; node server.js      # Terminal 1 (ganti N)
node seed.js; node seed-mk.js           # Terminal 2
npx autocannon -c 20 -d 15 http://localhost:3000/mahasiswa/2024007
npx autocannon -c 20 -d 15 http://localhost:3000/mahasiswa
npx autocannon -c 20 -d 15 http://localhost:3000/matakuliah
```

Padanan URL pada tugas: `/customers/7` = `/mahasiswa/2024007`, `/customers` = `/mahasiswa`, `/products` = `/matakuliah`.

Hasil (satu laptop, 20 koneksi, 15 detik):

| Shard | Endpoint | Req/s | Latensi rata-rata (ms) | p99 (ms) |
|---|---|---|---|---|
| 1 | /mahasiswa/2024007 | 1552,47 | 12,37 | 22 |
| 1 | /mahasiswa | 1203,41 | 16,12 | 29 |
| 1 | /matakuliah | 1488,74 | 12,92 | 18 |
| 2 | /mahasiswa/2024007 | 1451,47 | 13,27 | 22 |
| 2 | /mahasiswa | 770,54 | 25,45 | 39 |
| 2 | /matakuliah | 1403,47 | 13,74 | 23 |
| 3 | /mahasiswa/2024007 | 1352,60 | 14,27 | 23 |
| 3 | /mahasiswa | 705,07 | 27,85 | 40 |
| 3 | /matakuliah | 1375,67 | 14,02 | 21 |

Query satu shard dan baca replika relatif stabil, sedangkan scatter-gather melambat saat shard bertambah karena harus menanyai semua shard. Seluruh shard berjalan pada satu mesin sehingga tidak ada tambahan kapasitas nyata. Analisis lengkap ada di laporan.

## Laporan dan video

- Laporan: `Laporan_Praktikum_DDBMS.pdf`
- Video presentasi: [tautan YouTube]
