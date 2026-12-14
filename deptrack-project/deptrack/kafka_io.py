"""Thin Kafka producer/consumer wrappers (confluent-kafka).

Event envelope: {"source", "key", "fetched_at", "payload"}.
Producer: idempotent, acks=all. Consumer: manual commits *after* the DB transaction commits
(at-least-once delivery; the Postgres upserts are idempotent, so replays are harmless).
"""
import json
import logging
import time
from collections import Counter

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from . import config
from .utils import iso, utcnow

log = logging.getLogger(__name__)


def ensure_topics():
    admin = AdminClient({"bootstrap.servers": config.KAFKA_BOOTSTRAP})
    futures = admin.create_topics(
        [NewTopic(t, num_partitions=config.KAFKA_PARTITIONS, replication_factor=1)
         for t in config.ALL_TOPICS]
    )
    for topic, fut in futures.items():
        try:
            fut.result()
            log.info("created topic %s", topic)
        except KafkaException as e:
            if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


class EventProducer:
    def __init__(self):
        self._p = Producer(
            {
                "bootstrap.servers": config.KAFKA_BOOTSTRAP,
                "enable.idempotence": True,
                "acks": "all",
                "linger.ms": 50,
                "compression.type": "gzip",
            }
        )
        self.errors = []
        self.sent = 0

    def _cb(self, err, msg):
        if err is not None:
            self.errors.append(str(err))

    def send(self, topic: str, key: str, payload: dict, source: str):
        env = {"source": source, "key": key, "fetched_at": iso(utcnow()), "payload": payload}
        data = json.dumps(env, default=str).encode()
        while True:
            try:
                self._p.produce(topic, key=key.encode(), value=data, on_delivery=self._cb)
                break
            except BufferError:
                self._p.poll(1.0)
        self._p.poll(0)
        self.sent += 1

    def flush(self):
        remaining = self._p.flush(120)
        if remaining or self.errors:
            raise RuntimeError(
                f"Kafka delivery failed: {remaining} undelivered, errors={self.errors[:3]}"
            )


def _decode(msg) -> dict:
    raw = msg.value()
    try:
        env = json.loads(raw)
        if not isinstance(env, dict):
            raise ValueError("envelope is not an object")
    except Exception:
        env = {"_bad": (raw or b"")[:500].decode("utf-8", "replace")}
    env["topic"] = msg.topic()
    return env


def drain(topics, handler, group=None, batch_size=500, idle_timeout=20.0):
    """Consume until the topics have been idle for `idle_timeout` seconds.

    handler(list_of_envelopes) -> Counter-like stats. The offset commit happens only after
    the handler (and therefore its DB transaction) returned successfully.
    """
    consumer = Consumer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP,
            "group.id": group or config.KAFKA_GROUP,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe(list(topics))
    total, buf, last = Counter(), [], time.monotonic()

    def flush():
        nonlocal buf
        if buf:
            total.update(handler(buf))
            consumer.commit(asynchronous=False)
            buf = []

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                flush()
                if time.monotonic() - last > idle_timeout:
                    break
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(msg.error())
            last = time.monotonic()
            buf.append(_decode(msg))
            if len(buf) >= batch_size:
                flush()
    finally:
        consumer.close()
    return total
