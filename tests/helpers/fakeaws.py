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
