from __future__ import annotations

from typing import Any


class _Paginator:
    def __init__(self, pages: list[Any]):
        self._pages = pages

    def paginate(self, **kw):
        yield from self._pages


class FakeClient:
    def __init__(self, responses: dict[str, Any]):
        self.responses = responses
        self.calls: list[tuple[str, dict]] = []
        self._idx: dict[str, int] = {}

    def get_paginator(self, op: str) -> _Paginator:
        outer = self

        class P(_Paginator):
            def paginate(self, **kw):
                outer.calls.append((op, kw))
                yield from outer.responses[op]

        return P(self.responses[op])

    def __getattr__(self, op: str):
        if op.startswith("_") or op not in self.responses:
            raise AttributeError(op)

        def call(**kw):
            self.calls.append((op, kw))
            r = self.responses[op]
            if isinstance(r, list):
                i = self._idx.get(op, 0)
                self._idx[op] = i + 1
                r = r[i]
            if isinstance(r, Exception):
                raise r
            return r

        return call


class ListingEmr:
    """EMR fake for list_runs: list_clusters answers per filter (CreatedAfter vs
    ClusterStates) and list_steps per cluster, one response per page, newest first."""

    def __init__(self, created=(), active=(), steps=None):
        self.created, self.active = list(created), list(active)
        self.steps = steps or {}
        self.calls: list[tuple[str, dict]] = []
        self.step_pages: list[tuple[str, int]] = []  # (cluster id, page index) served

    def get_paginator(self, op: str):
        outer = self

        class P:
            def paginate(self, **kw):
                outer.calls.append((op, kw))
                if op == "list_clusters":
                    yield {"Clusters": outer.active if "ClusterStates" in kw else outer.created}
                    return
                pages = outer.steps.get(kw["ClusterId"], [])
                start = int(kw.get("Marker", 0))
                for i, page in enumerate(pages[start:], start):
                    outer.step_pages.append((kw["ClusterId"], i))
                    yield dict(page, Marker=str(i + 1)) if i + 1 < len(pages) else page

        return P()


class FakeS3:
    """S3 fake with arbitrary keys (including '..' and '//', which real S3 allows):
    ListObjectsV2 pages and GetObject bodies; errors maps a key to an exception."""

    def __init__(self, objects: dict[str, bytes], errors: dict[str, Exception] | None = None):
        self.objects = dict(objects)
        self.errors = errors or {}
        self.gets: list[str] = []

    def get_paginator(self, op: str):
        outer = self

        class P:
            def paginate(self, Bucket, Prefix="", **kw):
                yield {"Contents": [{"Key": k, "Size": len(v)}
                                    for k, v in sorted(outer.objects.items())
                                    if k.startswith(Prefix)]}

        return P()

    def get_object(self, Bucket, Key):
        import io

        self.gets.append(Key)
        if Key in self.errors:
            raise self.errors[Key]
        data = self.objects[Key]
        return {"Body": io.BytesIO(data), "ContentLength": len(data)}
