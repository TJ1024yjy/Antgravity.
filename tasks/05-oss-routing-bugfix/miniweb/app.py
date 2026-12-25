from __future__ import annotations

from typing import Callable

from miniweb.exceptions import HTTPException
from miniweb.headers import Headers
from miniweb.request import Request
from miniweb.response import JSONResponse, Response, TextResponse
from miniweb.router import Router
from miniweb.security import path_has_traversal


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
        cleaned = "/" + prefix.strip("/") if prefix.strip("/") else "/"
        self._mounts.append((cleaned, sub_app))

    @staticmethod
    def _coerce_response(result) -> Response:
        if isinstance(result, Response):
            return result
        if isinstance(result, (dict, list)):
            return JSONResponse(result)
        if isinstance(result, bytes):
            return Response(result)
        return TextResponse(str(result))

    def _find_exc_handler(self, exc: Exception) -> Callable | None:
        for cls in type(exc).__mro__:
            handler = self._exception_handlers.get(cls)
            if handler is not None:
                return handler
        return None

    def _exception_response(self, request: Request, exc: Exception) -> Response:
        handler = self._find_exc_handler(exc)
        if handler is not None:
            try:
                return self._coerce_response(handler(request, exc))
            except Exception:
                return JSONResponse({"detail": "Internal Server Error"}, status_code=500)
        if isinstance(exc, HTTPException):
            return JSONResponse(
                {"detail": exc.detail},
                status_code=exc.status_code,
                headers=exc.headers,
            )
        return JSONResponse({"detail": "Internal Server Error"}, status_code=500)

    @staticmethod
    def _mount_matches(path: str, prefix: str) -> bool:
        if prefix == "/":
            return path.startswith("/")
        return path == prefix or path.startswith(prefix + "/")

    def _dispatch_core(self, request: Request) -> Response:
        if path_has_traversal(request.path):
            return JSONResponse({"detail": "invalid path"}, status_code=400)

        path = request.path if request.path.startswith("/") else "/" + request.path

        # Pick the longest matching mount prefix on a complete segment boundary.
        best = None
        for prefix, sub_app in self._mounts:
            if self._mount_matches(path, prefix):
                if best is None or len(prefix) > len(best[0]):
                    best = (prefix, sub_app)
        if best is not None:
            prefix, sub_app = best
            if prefix == "/":
                sub_path = path
                new_root = request.root_path
            else:
                sub_path = path[len(prefix):]
                if not sub_path:
                    sub_path = "/"
                elif not sub_path.startswith("/"):
                    sub_path = "/" + sub_path
                parent_root = request.root_path.rstrip("/")
                new_root = parent_root + prefix
            sub_req = Request(
                method=request.method,
                path=sub_path,
                headers=request.headers,
                body=request.body,
                root_path=new_root,
            )
            # State and params belong to this logical request; share across mount.
            sub_req.state = request.state
            sub_req.params = request.params
            return sub_app._run_middlewares(sub_req)

        handler, params, allowed, head_fallback = self.router.resolve_detail(
            request.method, path
        )
        if handler is None:
            if allowed:
                return JSONResponse(
                    {"detail": "Method Not Allowed"},
                    status_code=405,
                    headers={"Allow": ", ".join(allowed)},
                )
            return JSONResponse({"detail": "Not Found"}, status_code=404)

        request.params.update(params)
        try:
            result = handler(request)
        except Exception as exc:
            return self._exception_response(request, exc)
        response = self._coerce_response(result)
        if request.method == "HEAD" and head_fallback:
            response.body = b""
        return response

    def _run_middlewares(self, request: Request) -> Response:
        def call_next(idx: int):
            if idx >= len(self._middlewares):
                return self._dispatch_core(request)
            mw = self._middlewares[idx]

            def next_fn(r=None):
                return call_next(idx + 1)

            return mw(request, next_fn)

        return call_next(0)

    def handle(
        self,
        method: str,
        path: str,
        headers: dict[str, str] | Headers | None = None,
        body: bytes = b"",
    ) -> Response:
        req = Request(method=method, path=path, headers=headers, body=body)
        try:
            return self._coerce_response(self._run_middlewares(req))
        except Exception as exc:
            return self._exception_response(req, exc)
