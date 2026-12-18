import json
import time
import unittest

import requests
import requests_mock

from dontforget.consumer import TOPIC, start_dontforget
from tests.kafka_stack import KafkaStack
from tests.support import EMAIL_PATH, EMAILER_URL, READER_EMAIL, expected_email, publish_suggestion


def setUpModule():
    global stack
    stack = KafkaStack().__enter__()


def tearDownModule():
    stack.__exit__(None, None, None)


class SuggestionProcessingTest(unittest.TestCase):
    """Given DontForget is reading the topic, and the Emailer is running. When a suggestion is published. Then the Emailer is called."""

    def test_a_suggestion_on_the_topic_is_emailed_to_its_reader(self):
        with requests_mock.Mocker() as emailer:
            emailer.post(EMAILER_URL + EMAIL_PATH, status_code=204)
            running = start_dontforget(bootstrap_servers=stack.bootstrap_servers, emailer_base_url=EMAILER_URL,
                                       session=requests.Session())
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
