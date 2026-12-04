"""
order_service.py  —  Order Service (Producer / HTTP Entry Point)
================================================================
Alur per request ``POST /orders``:

1. Membuat Root Span ``POST /orders`` (SpanKind.SERVER) -> Trace ID baru lahir di sini.
2. Membuat Child Span ``publish_order_created`` (SpanKind.PRODUCER).
3. INJECT Trace Context aktif (header W3C ``traceparent``) ke dalam headers pesan AMQP
   menggunakan ``TraceContextTextMapPropagator``.
4. Mempublikasikan pesan ke RabbitMQ lalu langsung membalas HTTP 202 (non-blocking).

Jalankan:  python src/order_service.py
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
import uuid

import pika
from flask import Flask, jsonify, request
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

SERVICE_NAME = "order-service"

# 1. Setup OpenTelemetry Tracer (dengan Resource service.name) + OTLP exporter ke Jaeger
tracer, provider = setup_tracing(SERVICE_NAME)
logger = setup_json_logger(SERVICE_NAME)
propagator = TraceContextTextMapPropagator()

app = Flask(__name__)
logging.getLogger("werkzeug").setLevel(logging.WARNING)  # kurangi noise log bawaan Flask


class RabbitPublisher:
    """Koneksi AMQP yang dipakai ulang (lebih efisien daripada buka-tutup per request).

    ``pika.BlockingConnection`` tidak thread-safe, sehingga akses dilindungi lock
    karena Flask melayani request secara multi-thread.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._connection = None
        self._channel = None

    def _connect(self) -> None:
        params = pika.ConnectionParameters(RABBITMQ_HOST, RABBITMQ_PORT, heartbeat=600)
        self._connection = pika.BlockingConnection(params)
        self._channel = self._connection.channel()
        declare_topology(self._channel)

    def publish(self, body: dict, headers: dict, message_id: str) -> None:
        properties = pika.BasicProperties(
            headers=headers,                 # <- Trace Context ikut di sini
            content_type="application/json",
            message_id=message_id,
            delivery_mode=2,                 # persistent
            timestamp=int(time.time()),
        )
        with self._lock:
            for attempt in (1, 2):           # satu kali retry bila koneksi putus
                try:
                    if self._connection is None or self._connection.is_closed:
                        self._connect()
                    self._channel.basic_publish(
                        exchange="",
                        routing_key=QUEUE_NAME,
                        body=json.dumps(body),
                        properties=properties,
                    )
                    return
                except pika.exceptions.AMQPError:
                    self._connection = None
                    if attempt == 2:
                        raise


publisher = RabbitPublisher()

DEFAULT_ORDER = {"order_id": "ORD-9982", "item": "Laptop", "amount": 15000000}


@app.route("/orders", methods=["POST"])
def create_order():
    # 2. Root Span untuk HTTP handler (awal mula Trace ID)
    with tracer.start_as_current_span("POST /orders", kind=SpanKind.SERVER) as root_span:
        root_span.set_attribute("http.request.method", "POST")
        root_span.set_attribute("http.route", "/orders")
        root_span.set_attribute("url.path", request.path)
        root_span.set_attribute("url.scheme", request.scheme)
        root_span.set_attribute("server.address", request.host.split(":")[0])
        root_span.set_attribute("user_agent.original", request.headers.get("User-Agent", ""))

        order_data = request.get_json(silent=True) or dict(DEFAULT_ORDER)
        order_id = order_data.get("order_id") or f"ORD-{uuid.uuid4().hex[:6].upper()}"
        order_data["order_id"] = order_id
        root_span.set_attribute("order.id", order_id)
        root_span.set_attribute("order.amount", float(order_data.get("amount", 0) or 0))
        logger.info("Order received", extra={"data": {"order_id": order_id}})

        # 3. Producer Span khusus untuk aksi publikasi ke Message Broker
        with tracer.start_as_current_span("publish_order_created", kind=SpanKind.PRODUCER) as pub_span:
            message_id = str(uuid.uuid4())
            headers: dict = {}
            # 4. INJECT Trace Context aktif -> headers["traceparent"] = 00-<trace_id>-<span_id>-<flags>
            propagator.inject(carrier=headers)
            headers[PUBLISHED_AT_HEADER] = int(time.time() * 1000)

            pub_span.set_attribute("messaging.system", "rabbitmq")
            pub_span.set_attribute("messaging.operation", "publish")
            pub_span.set_attribute("messaging.destination.name", QUEUE_NAME)
            pub_span.set_attribute("messaging.rabbitmq.destination.routing_key", QUEUE_NAME)
            pub_span.set_attribute("messaging.message.id", message_id)
            pub_span.set_attribute("network.peer.address", RABBITMQ_HOST)
            pub_span.set_attribute("network.peer.port", RABBITMQ_PORT)
            pub_span.add_event("trace_context.injected", {"traceparent": headers.get("traceparent", "")})

            try:
                publisher.publish(order_data, headers, message_id)
            except Exception as exc:  # broker tidak tersedia, dll.
                pub_span.record_exception(exc)
                pub_span.set_status(StatusCode.ERROR, str(exc))
                root_span.set_status(StatusCode.ERROR, "failed to publish event")
                root_span.set_attribute("http.response.status_code", 503)
                logger.error("Failed to publish order event", extra={"data": {"order_id": order_id, "error": str(exc)}})
                return jsonify({"status": "broker unavailable", "order_id": order_id}), 503

            logger.info(
                "Order event published",
                extra={"data": {"order_id": order_id, "message_id": message_id, "traceparent": headers["traceparent"]}},
            )

        trace_id = f"{root_span.get_span_context().trace_id:032x}"
        root_span.set_attribute("http.response.status_code", 202)
        return (
            jsonify(
                {
                    "status": "Order created & event published",
                    "order_id": order_id,
                    "message_id": message_id,
                    "trace_id": trace_id,
                }
            ),
            202,
        )


@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "ok", "service": SERVICE_NAME})


if __name__ == "__main__":
    # Catatan: soal memakai port 5000, tetapi pada Windows port 5000 sering masuk
    # "excluded port range" (dipakai sistem/Hyper-V). Default di sini 8000 dan
    # dapat diubah lewat env ORDER_SERVICE_PORT.
    port = int(os.getenv("ORDER_SERVICE_PORT", "8000"))
    logger.info(f"Order Service started on http://localhost:{port}")
    try:
        app.run(host="127.0.0.1", port=port, threaded=True)
    finally:
        provider.shutdown()  # flush sisa span ke Jaeger
