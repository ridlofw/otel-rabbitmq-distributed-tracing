"""
telemetry.py
============
Modul bersama (shared) untuk Order Service dan Notification Service.

Isi:
1. ``setup_tracing``  -> inisialisasi OpenTelemetry TracerProvider + OTLP exporter ke Jaeger.
2. ``JsonLogFormatter`` / ``setup_json_logger`` -> structured JSON logging yang
   OTOMATIS menyisipkan ``trace_id`` dan ``span_id`` dari span yang sedang aktif
   (log correlation).
3. ``declare_topology`` -> deklarasi queue utama, Dead Letter Exchange (DLX), dan
   Dead Letter Queue (DLQ) di RabbitMQ.
"""

from __future__ import annotations

import json
import logging
import os
import socket
import sys
import warnings
from datetime import datetime, timezone

from opentelemetry import trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

# --------------------------------------------------------------------------- #
# Konfigurasi umum (bisa dioverride lewat environment variable)
# --------------------------------------------------------------------------- #
OTLP_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "localhost:4317")
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", "5672"))

QUEUE_NAME = "order_notifications"           # antrean utama
DLX_NAME = "order_notifications.dlx"         # Dead Letter Exchange
DLQ_NAME = "order_notifications.dlq"         # Dead Letter Queue
PUBLISHED_AT_HEADER = "x-published-at-ms"    # epoch ms saat pesan dipublikasikan

# pika 1.5 menandai BlockingConnection sebagai deprecated (tetap berfungsi penuh dan
# dipakai pada contoh soal). Peringatan disembunyikan agar log JSON tetap bersih.
warnings.filterwarnings("ignore", message="BlockingConnection is deprecated")


# --------------------------------------------------------------------------- #
# 1. Tracing
# --------------------------------------------------------------------------- #
def setup_tracing(service_name: str, service_version: str = "1.0.0") -> tuple[trace.Tracer, TracerProvider]:
    """Membuat TracerProvider yang mengekspor span ke Jaeger via OTLP gRPC.

    PERBAIKAN terhadap kode contoh soal: ``Resource`` dengan atribut
    ``service.name`` WAJIB diisi. Tanpa ini Jaeger menampilkan service sebagai
    ``unknown_service`` sehingga order-service / notification-service tidak
    bisa dipilih di Jaeger UI.
    """
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter

    resource = Resource.create(
        {
            "service.name": service_name,
            "service.version": service_version,
            "service.namespace": "scalable-order-system",
            "service.instance.id": f"{socket.gethostname()}-{os.getpid()}",
            "deployment.environment": "local-docker",
        }
    )
    provider = TracerProvider(resource=resource)
    exporter = OTLPSpanExporter(endpoint=OTLP_ENDPOINT, insecure=True)
    # schedule_delay_millis kecil agar span cepat terlihat di Jaeger saat demo
    provider.add_span_processor(BatchSpanProcessor(exporter, schedule_delay_millis=1000))
    trace.set_tracer_provider(provider)
    return trace.get_tracer(service_name, service_version), provider


# --------------------------------------------------------------------------- #
# 2. Structured JSON logging dengan korelasi trace
# --------------------------------------------------------------------------- #
class JsonLogFormatter(logging.Formatter):
    """Formatter yang mengubah setiap LogRecord menjadi satu baris JSON.

    ``trace_id`` dan ``span_id`` diambil otomatis dari span yang sedang aktif
    sehingga developer tidak perlu mengopernya secara manual.
    """

    def __init__(self, service_name: str):
        super().__init__()
        self.service_name = service_name

    def format(self, record: logging.LogRecord) -> str:
        span_ctx = trace.get_current_span().get_span_context()
        payload = {
            "timestamp": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "service": self.service_name,
            "instance": f"pid-{os.getpid()}",
            "message": record.getMessage(),
            "trace_id": f"{span_ctx.trace_id:032x}" if span_ctx.is_valid else None,
            "span_id": f"{span_ctx.span_id:016x}" if span_ctx.is_valid else None,
            "data": getattr(record, "data", {}) or {},
        }
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False)


def setup_json_logger(service_name: str, logfile: str | None = None) -> logging.Logger:
    """Logger JSON ke stdout (dan opsional ke file .jsonl)."""
    logger = logging.getLogger(service_name)
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    logger.propagate = False

    formatter = JsonLogFormatter(service_name)
    stream = logging.StreamHandler(sys.stdout)
    stream.setFormatter(formatter)
    logger.addHandler(stream)

    if logfile:
        os.makedirs(os.path.dirname(logfile), exist_ok=True)
        fh = logging.FileHandler(logfile, encoding="utf-8")
        fh.setFormatter(formatter)
        logger.addHandler(fh)
    return logger


# --------------------------------------------------------------------------- #
# 3. Topologi RabbitMQ (queue + DLX + DLQ)
# --------------------------------------------------------------------------- #
def declare_topology(channel) -> None:
    """Deklarasi topologi secara idempotent (aman dipanggil Producer & Consumer).

    PERBAIKAN terhadap kode contoh soal: ``basic_nack(requeue=False)`` hanya
    memindahkan pesan ke DLQ bila queue utama memiliki argumen
    ``x-dead-letter-exchange``. Tanpa argumen ini pesan gagal DIBUANG.
    """
    channel.exchange_declare(exchange=DLX_NAME, exchange_type="direct", durable=True)
    channel.queue_declare(queue=DLQ_NAME, durable=True)
    channel.queue_bind(queue=DLQ_NAME, exchange=DLX_NAME, routing_key=DLQ_NAME)
    channel.queue_declare(
        queue=QUEUE_NAME,
        durable=True,
        arguments={
            "x-dead-letter-exchange": DLX_NAME,
            "x-dead-letter-routing-key": DLQ_NAME,
        },
    )
