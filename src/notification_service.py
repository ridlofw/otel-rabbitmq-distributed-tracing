"""
notification_service.py  —  Notification Service (Consumer / Worker)
====================================================================
Alur per pesan yang dikonsumsi dari queue ``order_notifications``:

1. Ambil headers pesan AMQP (carrier).
2. EXTRACT Trace Context (``traceparent``) memakai ``TraceContextTextMapPropagator``.
3. Buat Child Span ``process_notification`` (SpanKind.CONSUMER) dengan parent = konteks hasil
   ekstraksi, sehingga span ini tersambung ke trace milik Producer.
4. Structured JSON logging yang otomatis memuat ``trace_id`` & ``span_id``.
5. Bila gagal: ``record_exception`` + ``StatusCode.ERROR`` lalu ``basic_nack(requeue=False)``
   sehingga RabbitMQ memindahkan pesan ke Dead Letter Queue (DLQ).

Jalankan:
    python src/notification_service.py                    # mode normal
    python src/notification_service.py --no-propagation   # mode pembanding (trace terputus)
"""

from __future__ import annotations

import argparse
import json
import os
import random
import time

import pika
from opentelemetry import trace
from opentelemetry.trace import SpanKind, StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from telemetry import (
    PUBLISHED_AT_HEADER,
    QUEUE_NAME,
    RABBITMQ_HOST,
    RABBITMQ_PORT,
    declare_topology,
    setup_json_logger,
    setup_tracing,
)

SERVICE_NAME = "notification-service"
ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOG_FILE = os.path.join(ROOT_DIR, "results", "logs", "notification.jsonl")


class NotificationError(Exception):
    """Kesalahan bisnis saat memproses notifikasi."""


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Notification Service (RabbitMQ consumer)")
    p.add_argument("--no-propagation", action="store_true",
                   help="JANGAN extract traceparent (untuk membuktikan trace akan terputus)")
    p.add_argument("--min-ms", type=int, default=50, help="durasi simulasi kerja minimum (ms)")
    p.add_argument("--max-ms", type=int, default=250, help="durasi simulasi kerja maksimum (ms)")
    p.add_argument("--prefetch", type=int, default=1, help="basic_qos prefetch_count")
    return p.parse_args()


args = parse_args()

# 1. Setup OpenTelemetry Tracer + OTLP exporter, dan logger JSON
tracer, provider = setup_tracing(SERVICE_NAME)
logger = setup_json_logger(SERVICE_NAME, LOG_FILE)
propagator = TraceContextTextMapPropagator()


def send_notification(order_event: dict) -> None:
    """Simulasi pengiriman notifikasi (email/SMS) beserta validasi bisnis."""
    if order_event.get("simulate_error"):
        raise NotificationError("Simulated downstream failure: SMTP gateway timeout")
    amount = order_event.get("amount")
    if amount is None or float(amount) <= 0:
        raise NotificationError(f"Invalid order amount: {amount!r}")
    time.sleep(random.uniform(args.min_ms, args.max_ms) / 1000.0)


def callback(ch, method, properties, body: bytes) -> None:
    received_ms = time.time() * 1000

    # 2. Ambil headers dari pesan AMQP (carrier)
    headers = properties.headers if properties and properties.headers else {}

    # 3. Extract Trace Context dari headers -> parent context
    if args.no_propagation:
        parent_context = None            # sengaja diabaikan -> Trace ID baru (trace terputus)
    else:
        parent_context = propagator.extract(carrier=headers)

    # 4. Child Span CONSUMER terhubung ke span Producer
    with tracer.start_as_current_span(
        "process_notification", context=parent_context, kind=SpanKind.CONSUMER
    ) as consumer_span:
        published_ms = headers.get(PUBLISHED_AT_HEADER)
        queue_delay_ms = round(received_ms - float(published_ms), 2) if published_ms else None

        consumer_span.set_attribute("messaging.system", "rabbitmq")
        consumer_span.set_attribute("messaging.operation", "process")
        consumer_span.set_attribute("messaging.destination.name", QUEUE_NAME)
        consumer_span.set_attribute("messaging.message.id", properties.message_id or "")
        consumer_span.set_attribute("messaging.rabbitmq.delivery_tag", method.delivery_tag)
        consumer_span.set_attribute("messaging.rabbitmq.redelivered", bool(method.redelivered))
        consumer_span.set_attribute("trace_context.propagated", not args.no_propagation)
        if "traceparent" in headers:
            consumer_span.set_attribute("messaging.header.traceparent", str(headers["traceparent"]))
        if queue_delay_ms is not None:
            consumer_span.set_attribute("messaging.queue_delay_ms", queue_delay_ms)

        start = time.perf_counter()
        order_event: dict = {}
        try:
            order_event = json.loads(body)
            consumer_span.set_attribute("order.id", order_event.get("order_id", ""))
            consumer_span.add_event("notification.processing_started")

            send_notification(order_event)

            processing_ms = round((time.perf_counter() - start) * 1000, 2)
            consumer_span.set_attribute("notification.processing_ms", processing_ms)
            consumer_span.add_event("notification.sent", {"channel": "email"})
            logger.info(
                "Notification processed successfully",
                extra={"data": {**order_event, "queue_delay_ms": queue_delay_ms, "processing_ms": processing_ms}},
            )
            ch.basic_ack(delivery_tag=method.delivery_tag)

        except Exception as exc:
            # 5. Fault tolerance: catat error di span, log ERROR, kirim ke DLQ
            processing_ms = round((time.perf_counter() - start) * 1000, 2)
            consumer_span.record_exception(exc)
            consumer_span.set_status(StatusCode.ERROR, description=str(exc))
            consumer_span.set_attribute("notification.processing_ms", processing_ms)
            consumer_span.set_attribute("messaging.rabbitmq.dead_lettered", True)
            logger.error(
                f"Failed to process notification: {exc}",
                extra={"data": {**order_event, "error_type": type(exc).__name__, "routed_to": "DLQ"}},
            )
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
    # keluar dari blok `with` -> span di-end otomatis


def start_consumer() -> None:
    params = pika.ConnectionParameters(RABBITMQ_HOST, RABBITMQ_PORT, heartbeat=600)
    connection = pika.BlockingConnection(params)
    channel = connection.channel()
    declare_topology(channel)
    channel.basic_qos(prefetch_count=args.prefetch)
    channel.basic_consume(queue=QUEUE_NAME, on_message_callback=callback)
    mode = "NO-PROPAGATION (pembanding)" if args.no_propagation else "normal (W3C TraceContext extract)"
    logger.info(f"Notification Service Consumer started [{mode}]. Waiting for messages...")
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        channel.stop_consuming()
    finally:
        if connection.is_open:
            connection.close()
        provider.shutdown()


if __name__ == "__main__":
    start_consumer()
