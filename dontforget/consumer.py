"""Reads JSON suggestions from the suggestions topic, and emails each one to the Emailer, from a background thread."""

import json
import threading
import uuid

import requests
from kafka import KafkaConsumer
from kafka.serializer import Deserializer

from dontforget.email import email_for
from dontforget.emailer import EmailerClient

TOPIC = "ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic"
POLL_MILLISECONDS = 1000


class JsonValueDeserializer(Deserializer):
    def deserialize(self, topic, headers, data):
        return json.loads(data.decode("utf-8"))


def build_consumer(bootstrap_servers: str, group_id: str) -> KafkaConsumer:
    """A consumer that starts from the earliest message, and commits as it goes."""
    return KafkaConsumer(
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=JsonValueDeserializer(),
    )


class RunningDontForget:
    """A running DontForget. `stop()` ends the loop and closes the consumer, and re-raises any error the loop stopped with."""

    def __init__(self, stop_requested: threading.Event):
        self._stop_requested = stop_requested
        self._thread = None
        self.error = None

    def stop(self) -> None:
        self._stop_requested.set()
        if self._thread is not None:
            self._thread.join(timeout=30)
        if self.error is not None:
            raise self.error


def start_dontforget(*, bootstrap_servers: str, emailer_base_url: str, session: requests.Session,
                     consumer=None, group_id: str | None = None) -> RunningDontForget:
    """Starts reading from the topic. `consumer` is a kafka-python consumer; the default is built here, and can be given so that a
    test can wrap it. Returns once the consumer is subscribed."""
    if consumer is None:
        consumer = build_consumer(bootstrap_servers, group_id or "boot-dont-forget-" + uuid.uuid4().hex)
    consumer.subscribe([TOPIC])
    emailer = EmailerClient(session, emailer_base_url)
    stop_requested = threading.Event()
    running = RunningDontForget(stop_requested)

    def loop():
        try:
            while not stop_requested.is_set():
                for records in consumer.poll(timeout_ms=POLL_MILLISECONDS).values():
                    for record in records:
                        handle(record.value, emailer)
        except Exception as error:  # the loop stops, and the error is raised by stop(), so a failed email is not skipped silently
            running.error = error
        finally:
            consumer.close()

    running._thread = threading.Thread(target=loop, name="dontforget-consumer", daemon=True)
    running._thread.start()
    return running


def handle(value: dict, emailer: EmailerClient) -> None:
    emailer.send(email_for(value["email"], value["suggestion"]))
