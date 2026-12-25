from __future__ import annotations

import json

from miniweb.headers import Headers


class Response:
    def __init__(
        self,
        body: bytes | str = b"",
        status_code: int = 200,
        headers: Headers | dict[str, str] | None = None,
        media_type: str | None = None,
    ):
        self.status_code = status_code
        self.body = body.encode("utf-8") if isinstance(body, str) else body
        self.headers = headers if isinstance(headers, Headers) else Headers(headers)
        if media_type and "content-type" not in self.headers:
            self.headers.set("Content-Type", media_type)

    def set_cookie(
        self,
        name: str,
        value: str,
        path: str = "/",
        http_only: bool = False,
        secure: bool = False,
        same_site: str | None = None,
    ) -> None:
        parts = [f"{name}={value}", f"Path={path}"]
        if http_only:
            parts.append("HttpOnly")
        if secure:
            parts.append("Secure")
        if same_site:
            parts.append(f"SameSite={same_site}")
        self.headers.add("Set-Cookie", "; ".join(parts))

    @property
    def text(self) -> str:
        return self.body.decode("utf-8")

    def json(self):
        return json.loads(self.text)


class TextResponse(Response):
    def __init__(self, content: str, status_code: int = 200, headers=None):
        super().__init__(
            body=content,
            status_code=status_code,
            headers=headers,
            media_type="text/plain; charset=utf-8",
        )


class JSONResponse(Response):
    def __init__(self, content, status_code: int = 200, headers=None):
        super().__init__(
            body=json.dumps(content),
            status_code=status_code,
            headers=headers,
            media_type="application/json",
        )
