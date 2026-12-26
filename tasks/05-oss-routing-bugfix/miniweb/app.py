from __future__ import annotations

from typing import Callable

from miniweb.exceptions import HTTPException
from miniweb.headers import Headers
from miniweb.request import Request
from miniweb.response import JSONResponse, Response, TextResponse
from miniweb.router import Router
from miniweb.security import has_path_traversal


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
        stripped = prefix.strip("/")
        cleaned = "/" + stripped if stripped else "/"
        self._mounts.append((cleaned, sub_app))
        self._mounts.sort(key=lambda item: len(item[0]), reverse=True)

    def _find_exc_handler(self, exc: Exception) -> Callable | None:
        for cls in type(exc).__mro__:
            h = self._exception_handlers.get(cls)
            if h is not None:
                return h
        return None

    def _exc_to_response(self, request: Request, exc: Exception) -> Response:
        h = self._find_exc_handler(exc)
        if h is not None:
            return h(request, exc)
        if isinstance(exc, HTTPException):
            return JSONResponse(
                {"detail": exc.detail},
                status_code=exc.status_code,
                headers=exc.headers,
            )
        return JSONResponse({"detail": "Internal Server Error"}, status_code=500)

    def _dispatch_core(self, request: Request) -> Response:
        try:
            if has_path_traversal(request.path):
                raise HTTPException(400, "invalid path")

            for prefix, sub_app in self._mounts:
                if prefix == "/":
                    sub_path = request.path or "/"
                    new_root = request.root_path
                elif request.path == prefix or request.path.startswith(prefix + "/"):
                    sub_path = request.path[len(prefix):] or "/"
                    new_root = request.root_path.rstrip("/") + prefix
                else:
                    continue

                sub_req = Request(
                    method=request.method,
                    path=sub_path,
                    headers=request.headers,
                    body=request.body,
                    state=request.state,
                    root_path=new_root,
                )
                return sub_app._handle_request(sub_req)

            handler, params, allowed, strip_body = self.router.resolve_with_meta(
                request.method, request.path
            )
            if handler is None:
                if allowed:
                    return JSONResponse(
                        {"detail": "Method Not Allowed"},
                        status_code=405,
                        headers={"Allow": ", ".join(allowed)},
                    )
                return JSONResponse({"detail": "Not Found"}, status_code=404)

            request.params = dict(params)
            result = handler(request)
            if isinstance(result, Response):
                resp = result
            elif isinstance(result, (dict, list)):
                resp = JSONResponse(result)
            else:
                resp = TextResponse(str(result))

            if strip_body:
                resp.body = b""
            return resp
        except Exception as exc:
            return self._exc_to_response(request, exc)

    def _handle_request(self, req: Request) -> Response:
        def call_next(idx: int, current_req: Request) -> Response:
            if idx >= len(self._middlewares):
                return self._dispatch_core(current_req)
            mw = self._middlewares[idx]
            return mw(current_req, lambda r: call_next(idx + 1, r))

        try:
            return call_next(0, req)
        except Exception as exc:
            return self._exc_to_response(req, exc)

    def handle(
        self,
        method: str,
        path: str,
        headers: dict[str, str] | Headers | None = None,
        body: bytes = b"",
    ) -> Response:
        req = Request(method=method, path=path, headers=headers, body=body)
        return self._handle_request(req)
