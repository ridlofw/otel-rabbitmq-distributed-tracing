# End-to-End Distributed Tracing pada Pipeline Asinkron (RabbitMQ + OpenTelemetry + Jaeger)

![Python](https://img.shields.io/badge/Python-3.14-3776AB?logo=python&logoColor=white)
![OpenTelemetry](https://img.shields.io/badge/OpenTelemetry-1.45-425CC7?logo=opentelemetry&logoColor=white)
![RabbitMQ](https://img.shields.io/badge/RabbitMQ-3-FF6600?logo=rabbitmq&logoColor=white)
![Jaeger](https://img.shields.io/badge/Jaeger-all--in--one-66CFE3)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

Tugas Mandiri **Observability** — mata kuliah *Pengembangan Perangkat Lunak Scalable* (PACS262521),
Departemen Ilmu Komputer dan Elektronika, FMIPA, Universitas Gadjah Mada, 2026.

| | |
|---|---|
| Mahasiswa | Ridlo Fanata Wicaksana — 26/591572/NPA/20034 |
| Dosen | I Gede Mujiyatna, S.Kom., M.Kom. |
| Laporan | [`report/Laporan_Observability_Ridlo_Fanata_Wicaksana.pdf`](report/Laporan_Observability_Ridlo_Fanata_Wicaksana.pdf) |

## Ringkasan

Pada komunikasi asinkron melalui *message broker*, jejak eksekusi (trace) **terputus** karena Producer
dan Consumer berjalan di proses dan waktu yang berbeda. Proyek ini menyambungkannya kembali dengan
**manual context propagation** sesuai **W3C TraceContext**:

1. **Order Service** (Flask, Producer) membuat *root span* `POST /orders` (SERVER) dan *child span*
   `publish_order_created` (PRODUCER), lalu meng-**inject** header `traceparent` ke header pesan AMQP.
2. **RabbitMQ** meneruskan pesan beserta header tanpa mengubahnya.
3. **Notification Service** (pika, Consumer) meng-**extract** `traceparent` dan membuat span
   `process_notification` (CONSUMER) sebagai anak dari span PRODUCER, mencatat **log JSON** berisi
   `trace_id`/`span_id`, dan memindahkan pesan gagal ke **Dead Letter Queue**.
4. Semua span dikirim ke **Jaeger** via OTLP gRPC.

```
HTTP Client ──POST /orders──▶ Order Service ──publish + traceparent──▶ RabbitMQ ──▶ Notification Service
                               (SERVER, PRODUCER)                        │            (CONSUMER, JSON log)
                                      │                                  └── DLX ──▶ order_notifications.dlq
                                      └──────────── OTLP ──▶ Jaeger ◀──── OTLP ───────────┘
```

![Jaeger trace timeline](docs/screenshots/02_jaeger_trace_timeline.png)

## Hasil Utama

| Skenario | Hasil |
|---|---|
| S1 Happy path | 1 trace, 3 span (SERVER → PRODUCER → CONSUMER), 2 service |
| S2 Error path | span `StatusCode.ERROR` + exception event, 7 pesan di DLQ (header `traceparent` tetap utuh) |
| S3 Korelasi log | 307/307 log JSON cocok `trace_id` **dan** `span_id` dengan Jaeger |
| S4 Steady vs burst | P99 end-to-end 257 ms → 16.534 ms; 97% berasal dari *queueing delay* |
| S5 Tanpa propagation | 5/5 transaksi terpecah menjadi 2 trace terpisah |
| S6 3 consumer | P99 end-to-end turun 3,2× (16.534 ms → 5.149 ms) |

![Persentil](results/charts/percentiles_comparison.png)

## Perbaikan terhadap Kode Contoh Soal

1. **`Resource(service.name)`** ditambahkan — tanpa ini Jaeger menampilkan `unknown_service`.
2. **DLX/DLQ benar-benar dikonfigurasi** — `basic_nack(requeue=False)` tanpa `x-dead-letter-exchange` membuang pesan.
3. **Koneksi AMQP dipakai ulang** (thread-safe dengan lock) alih-alih buka-tutup per request.
4. **Log JSON otomatis** mengambil `trace_id`/`span_id` dari span aktif melalui `logging.Formatter`.
5. Port default **8000** (port 5000 sering dikunci Windows); dapat diubah via `ORDER_SERVICE_PORT`.

## Struktur Repositori

```
├── docker-compose.yml          # Jaeger + RabbitMQ
├── requirements.txt
├── src/
│   ├── telemetry.py            # tracer + Resource, logger JSON, topologi DLX/DLQ
│   ├── order_service.py        # Producer (Flask)
│   └── notification_service.py # Consumer (pika), --no-propagation untuk pembanding
├── scripts/
│   ├── run_all_scenarios.ps1   # jalankan S1–S6 + analisis dengan satu perintah
│   ├── send_sample_requests.ps1
│   ├── load_test.py
│   ├── analyze_traces.py       # Jaeger API → verifikasi, statistik, grafik, angka LaTeX
│   └── render_terminal.py
├── results/                    # logs/ (JSONL), data/ (CSV, summary.json), charts/ (PNG)
├── docs/screenshots/           # Jaeger, RabbitMQ, terminal
└── report/                     # sumber LaTeX + PDF laporan
```

## Cara Menjalankan

Prasyarat: Docker Desktop, Python 3.10+.

```powershell
# 1. Infrastruktur
docker compose up -d        # Jaeger UI http://localhost:16686 , RabbitMQ http://localhost:15672 (guest/guest)

# 2. Dependensi
python -m venv .venv
.\.venv\Scripts\pip install -r requirements.txt

# 3a. Manual (terminal terpisah)
.\.venv\Scripts\python src\order_service.py
.\.venv\Scripts\python src\notification_service.py
.\scripts\send_sample_requests.ps1          # happy path (ORD-1001)
.\scripts\send_sample_requests.ps1 -Error   # pesan gagal -> DLQ

# 3b. Otomatis: semua skenario + analisis + grafik
powershell -ExecutionPolicy Bypass -File .\scripts\run_all_scenarios.ps1
```

Lalu buka Jaeger UI → Service `order-service` → **Find Traces**.

Contoh `curl` (Linux/macOS/Git Bash):

```bash
curl -X POST http://localhost:8000/orders \
     -H "Content-Type: application/json" \
     -d '{"order_id": "ORD-1001", "item": "Buku Diktat Scalable", "amount": 150000}'
```

## Membangun Laporan

```powershell
powershell -ExecutionPolicy Bypass -File .\report\build.ps1   # pdflatex 3x
# atau, bila Perl tersedia: cd report; latexmk -pdf main.tex
```

Angka hasil pengujian di laporan dihasilkan otomatis dari data Jaeger ke `report/generated/numbers.tex`
oleh `scripts/analyze_traces.py`.

## Referensi

- W3C Trace Context — https://www.w3.org/TR/trace-context/
- OpenTelemetry Python — https://opentelemetry.io/docs/languages/python/
- OTel Semantic Conventions for Messaging — https://opentelemetry.io/docs/specs/semconv/messaging/
- RabbitMQ Dead Letter Exchanges — https://www.rabbitmq.com/docs/dlx
- Jaeger — https://www.jaegertracing.io/docs/
