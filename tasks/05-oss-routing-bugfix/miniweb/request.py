from __future__ import annotations

from miniweb.headers import Headers


class Request:
    def __init__(
        self,
        method: str,
        path: str,
        headers: Headers | dict[str, str] | None = None,
        body: bytes = b"",
        params: dict[str, str] | None = None,
        state: dict[str, object] | None = None,
        root_path: str = "",
    ):
        self.method = method.upper()
        self.path = path
        self.headers = headers if isinstance(headers, Headers) else Headers(headers)
        self.body = body
        # Each request owns fresh mappings; never use mutable default arguments.
        self.params = dict(params) if params is not None else {}
        self.state = dict(state) if state is not None else {}
        self.root_path = root_path
