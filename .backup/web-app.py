import os
import google.auth.transport.requests
import google.oauth2.id_token
import requests as http_client
import redis
from flask import Flask, request, Response, abort

from opentelemetry import trace
from opentelemetry.trace import SpanKind, StatusCode
from opentelemetry.propagate import set_global_textmap
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.resources import Resource
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.flask import FlaskInstrumentor
from opentelemetry.instrumentation.requests import RequestsInstrumentor
from opentelemetry.resourcedetector.gcp_resource_detector import GoogleCloudResourceDetector

# Use W3C traceparent only for both extraction and injection.
# Previously a CompositePropagator also injected X-Cloud-Trace-Context, which
# caused Cloud Run's proxy to create its own intermediate span and rewrite
# traceparent before it reached user-location's Flask app — producing a
# "missing span" in Cloud Trace between web's outgoing GET and user-location's /user.
set_global_textmap(TraceContextTextMapPropagator())

# ── OTel setup ──────────────────────────────────────────────────────────────
_project_id = os.environ.get("GOOGLE_CLOUD_PROJECT", "agentic-marketing-demo")
_region = os.environ.get("GOOGLE_CLOUD_REGION", "us-central1")

resource = GoogleCloudResourceDetector(raise_on_error=False).detect().merge(
    Resource.create({
        "service.name": "web",
        "service.namespace": "default",
        "gcp.project_id": _project_id,
        "gcp.apphub.application.container": f"projects/{_project_id}",
        "gcp.apphub.application.location": _region,
        "gcp.apphub.application.id": "apphub-demo",
        "gcp.apphub.workload.id": "web",
        "gcp.apphub.workload.criticality_type": "MISSION_CRITICAL",
        "gcp.apphub.workload.environment_type": "PRODUCTION",
    })
)

provider = TracerProvider(resource=resource)
_otlp_endpoint = os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT", "")
if _otlp_endpoint:
    # SimpleSpanProcessor exports synchronously — safe under gunicorn pre-fork
    # (BatchSpanProcessor's background thread dies in forked workers).
    provider.add_span_processor(SimpleSpanProcessor(OTLPSpanExporter()))
trace.set_tracer_provider(provider)

# Exclude metadata/token endpoints — they are internal noise.
RequestsInstrumentor().instrument(
    excluded_urls="metadata.google.internal,169.254.169.254,oauth2.googleapis.com"
)
app = Flask(__name__)
FlaskInstrumentor().instrument_app(app)
tracer = trace.get_tracer(__name__)

USER_SERVICE_URL = os.environ.get("USER_SERVICE_URL", "https://user-location-iupz3py3ha-uc.a.run.app").rstrip("/")
_auth_req = google.auth.transport.requests.Request()

# ── Redis (direct GKE → Memorystore) ────────────────────────────────────────
REDIS_HOST = os.environ.get("REDIS_HOST", "10.105.161.131")
REDIS_URI = f"//redis.googleapis.com/projects/{_project_id}/locations/{_region}/instances/apphub-redis"
redis_client = redis.Redis(host=REDIS_HOST, port=6379, decode_responses=True)


@app.route("/usercr")
def usercr():
    """Call Cloud Run user-location service and return the result."""
    user_id = request.args.get("user_id")
    if not user_id:
        return {"error": "user_id required"}, 400

    # CLIENT span with gcp.resource.name creates the AppHub topology edge
    # web → user-location for Cloud Run services.
    target_uri = f"//run.googleapis.com/projects/{_project_id}/locations/{_region}/services/user-location"
    with tracer.start_as_current_span(
        "user-location.get_user",
        kind=SpanKind.CLIENT,
        attributes={
            "peer.service": "user-location",
            "gcp.resource.name": target_uri,
        },
    ):
        token = google.oauth2.id_token.fetch_id_token(_auth_req, USER_SERVICE_URL)
        resp = http_client.get(
            f"{USER_SERVICE_URL}/user",
            params={"user_id": user_id},
            headers={"Authorization": f"Bearer {token}"},
        )

    return Response(resp.content, status=resp.status_code, content_type="application/json")


@app.route("/userdirect")
def userdirect():
    """Read directly from Redis (GKE → Memorystore), bypassing Cloud Run."""
    user_id = request.args.get("user_id")
    if not user_id:
        return {"error": "user_id required"}, 400

    with tracer.start_as_current_span(
        "web.redis_check",
        kind=SpanKind.CLIENT,
        attributes={
            "peer.service": "apphub-redis",
            "gcp.resource.name": REDIS_URI,
            "db.system": "redis",
            "net.peer.name": REDIS_HOST,
        },
    ) as span:
        try:
            cached_val = redis_client.get(user_id)
            if cached_val:
                return {"result": cached_val, "source": "gke-direct-cache"}
        except Exception as e:
            span.set_status(StatusCode.ERROR, str(e))

    return {"status": "miss", "detail": "key not in cache"}, 200


@app.route("/healthz")
def healthz():
    return {"status": "ok"}, 200


@app.route("/", defaults={"path": ""})
@app.route("/<path:path>")
def catch_all(path):
    abort(404)


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8080)
