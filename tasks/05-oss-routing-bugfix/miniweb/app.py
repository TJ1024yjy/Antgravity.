from __future__ import annotations

from typing import Callable

from miniweb.exceptions import HTTPException
from miniweb.headers import Headers
from miniweb.request import Request
from miniweb.response import JSONResponse, Response, TextResponse
from miniweb.router import Router
from miniweb.security import validate_request_path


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
        self._mounts.sort(key=lambda item: len(item[0]), reverse=True)

    def _find_exc_handler(self, exc: Exception) -> Callable | None:
        for cls in type(exc).__mro__:
            handler = self._exception_handlers.get(cls)
            if handler is not None:
                return handler
        return None

    def _to_response(self, result) -> Response:
        if isinstance(result, Response):
            return result
        if isinstance(result, (dict, list)):
            return JSONResponse(result)
        return TextResponse(str(result))

    def _handle_exception(self, request: Request, exc: Exception) -> Response:
        for cls in type(exc).__mro__:
            handler = self._exception_handlers.get(cls)
            if handler is not None:
                try:
                    return self._to_response(handler(request, exc))
                except Exception:
                    return JSONResponse({"detail": "Internal Server Error"}, status_code=500)
            if cls is HTTPException:
                return JSONResponse(
                    {"detail": exc.detail},
                    status_code=exc.status_code,
                    headers=exc.headers,
                )
        return JSONResponse({"detail": "Internal Server Error"}, status_code=500)

    def _dispatch_core(self, request: Request) -> Response:
        try:
            validate_request_path(request.path)

            for prefix, sub_app in self._mounts:
                if prefix == "/":
                    sub_path = request.path if request.path.startswith("/") else "/" + request.path
                    new_root_path = request.root_path.rstrip("/")
                elif request.path == prefix or request.path.startswith(prefix + "/"):
                    sub_path = request.path[len(prefix):] or "/"
                    base_root = request.root_path.rstrip("/")
                    new_root_path = f"{base_root}{prefix}"
                else:
                    continue

                sub_req = Request(
                    method=request.method,
                    path=sub_path,
                    headers=request.headers,
                    body=request.body,
                    root_path=new_root_path,
                )
                sub_req.state = request.state
                resp = sub_app._handle_request(sub_req)
                if request.method == "HEAD":
                    resp.body = b""
                return resp

            handler, params, allowed = self.router.resolve(request.method, request.path)
            if handler is None:
                if allowed:
                    resp = JSONResponse(
                        {"detail": "Method Not Allowed"},
                        status_code=405,
                        headers={"Allow": ", ".join(allowed)},
                    )
                else:
                    resp = JSONResponse({"detail": "Not Found"}, status_code=404)
            else:
                request.params = dict(params)
                resp = self._to_response(handler(request))
        except Exception as exc:
            resp = self._handle_exception(request, exc)

        if request.method == "HEAD":
            resp.body = b""
        return resp

    def _handle_request(self, req: Request) -> Response:
        middlewares = self._middlewares

        def call_next(idx: int, cur_req: Request) -> Response:
            if idx >= len(middlewares):
                return self._dispatch_core(cur_req)
            mw = middlewares[idx]
            return mw(cur_req, lambda r: call_next(idx + 1, r))

        try:
            resp = self._to_response(call_next(0, req))
        except Exception as exc:
            resp = self._handle_exception(req, exc)

        if req.method == "HEAD":
            resp.body = b""
        return resp

    def handle(
        self,
        method: str,
        path: str,
        headers: dict[str, str] | Headers | None = None,
        body: bytes = b"",
    ) -> Response:
        req_headers = Headers(headers) if headers is not None else Headers()
        req = Request(method=method, path=path, headers=req_headers, body=body)
        return self._handle_request(req)
