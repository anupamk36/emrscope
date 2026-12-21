"""Hand-written stand-in for requests.Session: routes GETs by URL path, never touches the network."""
from __future__ import annotations

import io
import zipfile
from urllib.parse import urlsplit

PRESIGNED_TOKEN = "SECRET-PRESIGNED-TOKEN-0123456789"
PRESIGNED_URL = ("https://p-abc123.emrappui-prod.eu-central-1.amazonaws.com/shs/"
                 f"?authToken={PRESIGNED_TOKEN}")


class FakeResponse:
    def __init__(self, status: int = 200, body: bytes = b"", json_data=None,
                 content_type: str = "application/octet-stream"):
        self.status_code = status
        self._body = body
        self._json = json_data
        self.headers = {"content-type": "application/json" if json_data is not None
                        else content_type}
        self.closed = False

    @property
    def ok(self) -> bool:
        return self.status_code < 400

    def json(self):
        if self._json is None:
            raise ValueError("not JSON")
        return self._json

    def iter_content(self, chunk_size: int = 1):
        stream = io.BytesIO(self._body)
        while chunk := stream.read(chunk_size):
            yield chunk

    def close(self) -> None:
        self.closed = True


class FakeHttp:
    """routes maps a URL path to a FakeResponse, or an exception to raise. Unknown paths
    answer 404. calls records (path, kwargs) for every GET."""

    def __init__(self, routes: dict):
        self.routes = dict(routes)
        self.calls: list[tuple[str, dict]] = []
        self.closed = False

    def get(self, url: str, **kw):
        path = urlsplit(url).path
        self.calls.append((path, kw))
        r = self.routes.get(path, FakeResponse(404))
        if isinstance(r, Exception):
            raise r
        return r

    def close(self) -> None:
        self.closed = True


def make_zip(members: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, data in members.items():
            zf.writestr(name, data)
    return buf.getvalue()


def shs_routes(app_id: str, zip_bytes: bytes, listed=None) -> dict:
    """The happy-path routes of the persistent UI's Spark History Server."""
    apps = [{"id": a} for a in (listed if listed is not None else [app_id])]
    return {
        "/shs/": FakeResponse(200, b"<html></html>", content_type="text/html"),
        "/shs/api/v1/applications": FakeResponse(200, json_data=apps),
        f"/shs/api/v1/applications/{app_id}/logs": FakeResponse(200, zip_bytes),
    }
