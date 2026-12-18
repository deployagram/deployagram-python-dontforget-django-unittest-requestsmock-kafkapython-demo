import json
import time
import unittest

import requests
import requests_mock
from deployagram_kafka import connect_kafka, disconnect_kafka
from deployagram_kafka_python import RecordingConsumer
from deployagram_requests_mock import RecordingRequestsMock
from deployagram_unittest import DeployagramTestCase, shared_environment

from dontforget.consumer import build_consumer, start_dontforget
from tests.kafka_stack import KAFKA_NETWORK_BROKER, KafkaStack
from tests.support import CALLER, EMAIL_PATH, EMAILER, EMAILER_URL, READER_EMAIL, deployagram_logger, expected_email, publish_suggestion

stack = None
environment = None


def setUpModule():
    """Kafka, started once for this module and stopped after it. The Collector is attached to the Kafka network for the module,
    and detached before the network is removed."""
    global stack, environment
    environment = shared_environment()
    stack = KafkaStack().__enter__()
    try:
        connect_kafka(environment, network=stack.network.name, broker_address=KAFKA_NETWORK_BROKER)
    except BaseException:
        stack.__exit__(None, None, None)
        raise


def tearDownModule():
    try:
        disconnect_kafka(environment, network=stack.network.name)
    finally:
        stack.__exit__(None, None, None)


class SuggestionProcessingTest(DeployagramTestCase):
    """Given DontForget is reading the topic, and the Emailer is running. When a suggestion is published. Then the Emailer is called.

    Each record is reported to the Collector as DontForget reads it, and each Emailer call as it is made."""

    deployagram_name = CALLER
    deployagram_proxy = False

    def test_a_suggestion_on_the_topic_is_emailed_to_its_reader(self):
        logger = deployagram_logger()
        consumer = RecordingConsumer(build_consumer(stack.bootstrap_servers, "boot-dont-forget-test"), logger, CALLER)
        with requests_mock.Mocker() as emailer:
            RecordingRequestsMock(logger, caller=CALLER, callee=EMAILER).register(emailer, "POST", EMAILER_URL + EMAIL_PATH, status=204)
            running = start_dontforget(bootstrap_servers=stack.bootstrap_servers, emailer_base_url=EMAILER_URL,
                                       session=requests.Session(), consumer=consumer)
            try:
                publish_suggestion(stack.bootstrap_servers, READER_EMAIL)
                wait_for_calls(emailer, 1)
            finally:
                running.stop()

        self.assertEqual(1, emailer.call_count)
        self.assertEqual(expected_email(READER_EMAIL), json.loads(emailer.request_history[0].body))


class EmailTest(unittest.TestCase):
    def test_the_body_names_the_book_and_the_first_word_of_each_author(self):
        from dontforget.email import email_for

        email = email_for(READER_EMAIL, {"name": "Refactoring", "edition": "1st", "format": "paperback",
                                         "authors": ["Fowler Martin", "Beck Kent"]})

        self.assertEqual(expected_email(READER_EMAIL), email)

    def test_an_author_with_no_name_gives_an_empty_surname(self):
        from dontforget.email import surnames

        self.assertEqual("Fowler, ", surnames(["Fowler Martin", "   "]))


def wait_for_calls(mock, count, seconds=15):
    deadline = time.monotonic() + seconds
    while mock.call_count < count and time.monotonic() < deadline:
        time.sleep(0.1)
