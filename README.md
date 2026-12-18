# Deployagram Python DontForget Demo (Django, unittest, requests-mock, kafka-python)

A Django service that reads suggestions from a Kafka topic that another organisation publishes to, and emails each reader through the
Emailer. DontForget is an HTTP client (of the Emailer) and a Kafka consumer. The tests are unittest, with `requests-mock` standing in for
the Emailer and Kafka started in Docker through Testcontainers.

## What it does

* It reads JSON messages from `ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic`. Kafka does not allow `:` in a topic
  name, so the topic name uses `__COLON__` in its place. The consumer starts from the earliest message.
* For each message it posts an email to the Emailer: `POST /Emailer/email` with `Accept: application/json`, and a body of
  `{ email, subject, body }`.
* The body names the book and the first word of each author's name, for example "We think you've recently considered Refactoring
  (Fowler, Beck). The 1st edition is available in paperback!"
* A failed Emailer call stops the consumer loop, and the error is raised by `stop()`. A failed email is not skipped silently.

DontForget has no business endpoints. Its work is the management command that reads the topic. The one route, `GET /DontForget/status`,
reports that it is reading.

## Tech

* Python 3.13, Django 5.2 (no database), `requests`, kafka-python 3.0 for the consumer
* unittest for the tests, requests-mock for the Emailer
* Testcontainers starts Kafka in Docker for the tests. Docker must be running

## Project layout

```
dontforget/
    consumer.py                   reads the topic on a background thread, and emails each suggestion
    email.py                      the email for a suggestion, and the author surnames
    emailer.py                    POST /Emailer/email, through a requests session
    views.py                      GET /DontForget/status
    management/commands/read_suggestions.py   runs DontForget until interrupted
dontforget_project/
    settings.py, urls.py, wsgi.py
tests/
    __init__.py                   sets up Django for the tests
    kafka_stack.py                Kafka in Docker, on a network of its own
    support.py                    the test data, and the publisher that writes the suggestion as JSON
    test_dontforget_processing.py the suggestion is emailed; the email's body and surnames (Deployagram instrumented)
```

## Run the application

It needs Kafka, and an Emailer to call. The settings come from the environment: `KAFKA_BROKERS` (default `localhost:9092`) and
`EMAILER_BASE_URL` (default `http://localhost:9001`).

```bash
.venv/bin/python manage.py read_suggestions
```

## Run the tests

```bash
python3.13 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python -m unittest
```

## Deployagram

The tests are instrumented with Deployagram. The calls are recorded on the Collector:

| Call | How it is recorded |
|---|---|
| Kafka → DontForget (the consumed message) | `deployagram-kafka-python` `RecordingConsumer` records each record as it is read, before DontForget handles it |
| DontForget → Emailer (the HTTP call) | `deployagram-requests-mock` `RecordingRequestsMock` records each stubbed call from the stub's answer callback |

* `tests/__init__.py` starts the Collector in Kafka runtime mode. The Kafka test starts Kafka in Docker on a network of its own, attaches
  the Collector to that network, and detaches it at the end.
* There is no Proxy, so the run does not start one. The Emailer is named `ORG_ctm_01m2zttafctbr81r36aem7z8qw:Emailer`.
* Each test's end is marked as `DontForget.<test method>` (`deployagram-unittest`).
* `.github/workflows/prod-release.yml` starts a Collector before the build, marks the test run complete, runs the contract query, flushes the
  run to Deployagram Cloud, and runs the contract check.

To run the tests with Deployagram, copy the `.env` and `.deployagram` files into this folder. Neither is checked in.

The `deployagram-*` packages (`deployagram-environment`, `deployagram-kafka`, `deployagram-kafka-python`, `deployagram-requests-mock`, `deployagram-unittest`, `deployagram-core`, `deployagram-logger-client`) are pinned in `requirements.txt`, so `pip install -r requirements.txt` installs them from PyPI.

## License Files

You will need to obtain a license to be able to use Deployagram. This can be done through the deployagram.com site.
