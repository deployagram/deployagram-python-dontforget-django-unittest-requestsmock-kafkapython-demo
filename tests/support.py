"""Test data, and the publisher the When step uses: a suggestion as JSON on the topic, keyed by the reader's email."""

import json

from kafka import KafkaProducer
from kafka.serializer import Serializer

# The cross-org topic. ":" is not legal in a Kafka topic name, so "__COLON__" stands in for it.
TOPIC = "ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic"
EMAILER_URL = "http://localhost:9001"
EMAIL_PATH = "/Emailer/email"

READER_EMAIL = "test@deployagram.com"
BOOK = {"name": "Refactoring", "edition": "1st", "format": "paperback", "authors": ["Fowler Martin", "Beck Kent"]}

SUBJECT = "Don't forget to check this out!"
BODY = "We think you've recently considered Refactoring (Fowler, Beck). The 1st edition is available in paperback!"


def expected_email(address: str) -> dict:
    return {"email": address, "subject": SUBJECT, "body": BODY}


class EmailKeySerializer(Serializer):
    def serialize(self, topic, headers, data):
        return data.encode("utf-8")


class JsonValueSerializer(Serializer):
    def serialize(self, topic, headers, data):
        return json.dumps(data).encode("utf-8")


def publish_suggestion(bootstrap_servers: str, address: str) -> None:
    """Writes a suggestion for `address` to the topic as JSON, and waits for Kafka to confirm it."""
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        key_serializer=EmailKeySerializer(),
        value_serializer=JsonValueSerializer(),
    )
    try:
        producer.send(TOPIC, key=address, value={"email": address, "suggestion": BOOK}).get(timeout=10)
    finally:
        producer.close()


# The names Deployagram records the calls by: DontForget calls the Emailer, namespaced as the Emailer is.
CALLER = "DontForget"
EMAILER = "ORG_ctm_01m2zttafctbr81r36aem7z8qw:Emailer"


def deployagram_logger():
    from deployagram_unittest import shared_environment

    return shared_environment().logger_client()
