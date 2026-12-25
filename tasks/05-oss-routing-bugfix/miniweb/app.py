from __future__ import annotations

from typing import Callable

from miniweb.exceptions import HTTPException
from miniweb.headers import Headers
from miniweb.request import Request
from miniweb.response import JSONResponse, Response, TextResponse
from urllib.parse import unquote

from miniweb.router import Router


class MiniWeb:
    def __init__(self):
        self.router = Router()
        self._middlewares: list[Callable] = []
        self._exception_handlers: dict[type[Exception], Callable] = {}
        self._mounts: list[tuple[str, "MiniWeb"]] = []

    def route(self, path: str, methods: list[str] | None = None):
        allowed = methods or ["GET"]

        def decorator(fn: Callable):
            self.router.add_route(path, allowed, fn)
            return fn

        return decorator

    def use(self, middleware: Callable):
        self._middlewares.append(middleware)
        return middleware

    def exception_handler(self, exc_type: type[Exception]):
        def decorator(fn: Callable):
            self._exception_handlers[exc_type] = fn
            return fn

        return decorator

    def mount(self, prefix: str, sub_app: "MiniWeb") -> None:
        cleaned = "/" + prefix.strip("/")
        self._mounts.append((cleaned, sub_app))
        # Do NOT extend parent middlewares with sub-app middlewares: middleware isolation.

    def _find_exc_handler(self, exc: Exception) -> Callable | None:
        exc_cls = type(exc)
        candidates = [
            cls for cls in self._exception_handlers
            if issubclass(exc_cls, cls)
        ]
        if not candidates:
            return None
        # Most specific superclass first (earliest in MRO).
        candidates.sort(key=lambda cls: exc_cls.__mro__.index(cls))
        return self._exception_handlers[candidates[0]]

    def _error_response(self, req: Request, exc: Exception) -> Response:
        handler = self._find_exc_handler(exc)
        if handler is not None:
            result = handler(req, exc)
            if isinstance(result, Response):
                return result
            return JSONResponse(result)

        if isinstance(exc, HTTPException):
            return JSONResponse({"detail": exc.detail}, status_code=exc.status_code, headers=dict(exc.headers))
        return JSONResponse({"detail": "Internal Server Error"}, status_code=500)

    @staticmethod
    def _normalize_result(result) -> Response:
        if isinstance(result, Response):
            return result
        if isinstance(result, (dict, list)):
            return JSONResponse(result)
        return TextResponse(str(result))

    def _dispatch_core(self, request: Request) -> Response:
        clean_req_path = request.path.split("?", 1)[0].split("#", 1)[0]
        for prefix, sub_app in self._mounts:
            matches = clean_req_path == prefix or clean_req_path.startswith(prefix.rstrip("/") + "/")
            if matches:
                if prefix == "/":
                    sub_path = clean_req_path
                else:
                    sub_path = clean_req_path[len(prefix):] or "/"
                if not sub_path.startswith("/"):
                    sub_path = "/" + sub_path
                parent_root = request.root_path.rstrip("/")
                sub_root = parent_root + prefix if prefix != "/" else parent_root
                sub_req = Request(
                    method=request.method,
                    path=sub_path,
                    headers=request.headers,
                    body=request.body,
                    params=dict(request.params),
                    state=request.state,
                    root_path=sub_root,
                )
                return sub_app._handle_request(sub_req)

        handler, params, allowed = self.router.resolve(request.method, request.path)
        if handler is None:
            if allowed:
                resp = JSONResponse({"detail": "Method Not Allowed"}, status_code=405)
                resp.headers.set("Allow", ", ".join(allowed))
                return resp
            return JSONResponse({"detail": "Not Found"}, status_code=404)

        request.params.update(params)
        result = handler(request)
        return self._normalize_result(result)

    def _handle_request(self, req: Request) -> Response:
        # Reject traversal segments in the request path outright (including encoded/double-encoded).
        probe = req.path
        for _ in range(4):
            nxt = unquote(probe)
            if nxt == probe:
                break
            probe = nxt
        probe_parts = probe.replace("\\", "/").split("/")
        if ".." in probe_parts:
            return self._error_response(req, HTTPException(400, "invalid path"))

        # Innermost core converts handler/core exceptions to Responses so outer
        # middlewares receive the error Response and can run post-processing.
        def core_terminal(r: Request) -> Response:
            try:
                return self._dispatch_core(r)
            except Exception as exc:
                return self._error_response(r, exc)

        def call_next(idx: int):
            def _next(r: Request):
                if idx >= len(self._middlewares):
                    return core_terminal(r)
                mw = self._middlewares[idx]
                return mw(r, lambda r2=r: call_next(idx + 1)(r2))
            return _next

        # Outer safety net catches exceptions raised by middleware itself.
        try:
            resp = call_next(0)(req)
            return self._normalize_result(resp)
        except Exception as exc:
            return self._error_response(req, exc)

    def handle(
        self,
        method: str,
        path: str,
        headers: dict[str, str] | Headers | None = None,
        body: bytes = b"",
    ) -> Response:
        req = Request(method=method, path=path, headers=headers, body=body)
        resp = self._handle_request(req)
        if req.method == "HEAD" and resp.body:
            resp.body = b""
        return resp
