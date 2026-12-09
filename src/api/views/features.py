import simplejson
from django import http
from django.conf import settings
from django.utils.decorators import method_decorator
from django.views import View
from django.views.decorators.csrf import csrf_exempt


def _json_response(data: dict, status: int = 200) -> http.HttpResponse:
    return http.HttpResponse(
        headers={"Content-Type": "application/json"},
        content=simplejson.dumps(data),
        status=status,
    )


@method_decorator(csrf_exempt, name="dispatch")
class FeaturesView(View):
    """GET /api/features/: which product features this environment shows. Public (read before login)."""

    def get(self, request: http.HttpRequest) -> http.HttpResponse:
        return _json_response({"lanyard": bool(settings.LANYARD_ENABLED)})
