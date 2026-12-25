from __future__ import annotations

from miniweb.headers import Headers


class Request:
    """HTTP Request object (contains legacy mutable-default state bleed bug)."""

    def __init__(
        self,
        method: str,
        path: str,
        headers: Headers | dict[str, str] | None = None,
        body: bytes = b"",
        params: dict[str, str] = {},
        state: dict[str, object] = {},
        root_path: str = "",
    ):
        self.method = method.upper()
        self.path = path
        self.headers = headers if isinstance(headers, Headers) else Headers(headers)
        self.body = body
        # Bug: mutable default dicts shared across requests!
        self.params = params
        self.state = state
        self.root_path = root_path
