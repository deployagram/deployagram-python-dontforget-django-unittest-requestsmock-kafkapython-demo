from django.urls import path

from dontforget import views

urlpatterns = [
    path("DontForget/status", views.status),
]
