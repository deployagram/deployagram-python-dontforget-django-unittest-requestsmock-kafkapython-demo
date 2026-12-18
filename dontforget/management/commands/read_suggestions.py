import os
import time

import requests
from django.core.management.base import BaseCommand

from dontforget.consumer import start_dontforget


class Command(BaseCommand):
    help = "Reads suggestions from the topic and emails each one to the Emailer, until interrupted."

    def handle(self, *args, **options):
        running = start_dontforget(
            bootstrap_servers=os.environ.get("KAFKA_BROKERS", "localhost:9092"),
            emailer_base_url=os.environ.get("EMAILER_BASE_URL", "http://localhost:9001"),
            session=requests.Session(),
        )
        self.stdout.write("Reading suggestions. Interrupt to stop.")
        try:
            while running.error is None:
                time.sleep(1)
        except KeyboardInterrupt:
            pass
        finally:
            running.stop()
