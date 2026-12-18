import os

import django
from django.test.utils import setup_test_environment

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "dontforget_project.settings")
django.setup()
setup_test_environment()
