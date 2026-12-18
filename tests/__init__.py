import os
from pathlib import Path

import django
from django.test.utils import setup_test_environment

from deployagram_kafka import KAFKA_COLLECTOR_ENVIRONMENT
from deployagram_unittest import shared_environment

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "dontforget_project.settings")
django.setup()
setup_test_environment()

# One stack for the run: the Collector, in Kafka runtime mode. No Proxy: the Emailer is stubbed in-process.
ROOT = Path(__file__).resolve().parent.parent
shared_environment(ROOT, proxy=False, collector_env=KAFKA_COLLECTOR_ENVIRONMENT)
