from __future__ import annotations


class HTTPException(Exception):
    def __init__(
        self,
        status_code: int,
        detail: str = "",
        headers: dict[str, str] | None = None,
    ):
        super().__init__(detail or f"HTTP {status_code}")
        self.status_code = status_code
        self.detail = detail
        self.headers = dict(headers) if headers else {}
