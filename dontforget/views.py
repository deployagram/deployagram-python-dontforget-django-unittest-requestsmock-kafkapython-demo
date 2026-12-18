from django.http import JsonResponse

from dontforget.consumer import TOPIC


def status(request):
    """DontForget has no business endpoints: its work is reading the topic. This route reports that it is reading."""
    return JsonResponse({"topic": TOPIC, "reading": True})
