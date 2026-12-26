from __future__ import annotations

from typing import Callable

from miniweb.exceptions import HTTPException
from miniweb.headers import Headers
from miniweb.request import Request
from miniweb.response import JSONResponse, Response, TextResponse
from miniweb.router import Router
from miniweb.security import validate_request_path


def _coerce_response(result: object) -> Response:
    if isinstance(result, Response):
        return result
    if isinstance(result, (dict, list)):
        return JSONResponse(result)
    return TextResponse(str(result))


def _normalize_mount_prefix(prefix: str) -> str:
    parts = [p for p in prefix.split("/") if p]
    return "/" + "/".join(parts)


def _join_root_path(parent_root: str, prefix: str) -> str:
    base = parent_root.rstrip("/")
    if prefix == "/":
        return base
    return f"{base}{prefix}"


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
        cleaned = _normalize_mount_prefix(prefix)
        self._mounts.append((cleaned, sub_app))

    def _find_exc_handler(
        self,
        exc: Exception,
        fallback_apps: tuple["MiniWeb", ...] = (),
    ) -> Callable | None:
        apps = (self, *fallback_apps)
        for cls in type(exc).__mro__:
            for app in apps:
                handler = app._exception_handlers.get(cls)
                if handler is not None:
                    return handler
            if cls is HTTPException:
                # Default HTTPException handling takes priority over a generic
                # Exception catch-all unless HTTPException (or a subclass) was
                # explicitly registered.
                return None
        return None

    def _handle_exception(
        self,
        request: Request,
        exc: Exception,
        fallback_apps: tuple["MiniWeb", ...] = (),
    ) -> Response:
        handler = self._find_exc_handler(exc, fallback_apps=fallback_apps)
        if handler is not None:
            try:
                return _coerce_response(handler(request, exc))
            except Exception:
                return JSONResponse({"detail": "Internal Server Error"}, status_code=500)
        if isinstance(exc, HTTPException):
            return JSONResponse(
                {"detail": exc.detail},
                status_code=exc.status_code,
                headers=exc.headers,
            )
        return JSONResponse({"detail": "Internal Server Error"}, status_code=500)

    def _match_mount(self, raw_path: str) -> tuple[str, "MiniWeb"] | None:
        # Match longest prefix first, strictly on complete path segment boundaries
        req_path = raw_path if raw_path.startswith("/") else "/" + raw_path
        best: tuple[str, MiniWeb] | None = None
        for prefix, sub_app in self._mounts:
            if prefix == "/":
                matched = True
            else:
                matched = req_path == prefix or req_path.startswith(prefix + "/")
            if matched:
                if best is None or len(prefix) > len(best[0]):
                    best = (prefix, sub_app)
        return best

    def _dispatch_core(
        self,
        request: Request,
        fallback_apps: tuple["MiniWeb", ...] = (),
    ) -> Response:
        try:
            validate_request_path(request.path)

            raw_path, sep, query = request.path.partition("?")
            mount_match = self._match_mount(raw_path)
            if mount_match is not None:
                prefix, sub_app = mount_match
                norm_raw = raw_path if raw_path.startswith("/") else "/" + raw_path
                if prefix == "/":
                    stripped = norm_raw or "/"
                else:
                    stripped = norm_raw[len(prefix):] or "/"
                sub_path = f"{stripped}{sep}{query}" if sep else stripped
                sub_req = Request(
                    method=request.method,
                    path=sub_path,
                    headers=request.headers,
                    body=request.body,
                    params={},
                    state=request.state,
                    root_path=_join_root_path(request.root_path, prefix),
                )
                return sub_app._handle_request(
                    sub_req,
                    fallback_apps=(self, *fallback_apps),
                )

            handler, params, allowed = self.router.resolve(request.method, request.path)
            if handler is None:
                if allowed:
                    return JSONResponse(
                        {"detail": "Method Not Allowed"},
                        status_code=405,
                        headers={"Allow": ", ".join(allowed)},
                    )
                return JSONResponse({"detail": "Not Found"}, status_code=404)

            request.params.update(params)
            resp = _coerce_response(handler(request))
            if request.method == "HEAD":
                resp.body = b""
            return resp
        except Exception as exc:
            return self._handle_exception(request, exc, fallback_apps=fallback_apps)

    def _handle_request(
        self,
        req: Request,
        fallback_apps: tuple["MiniWeb", ...] = (),
    ) -> Response:
        middlewares = tuple(self._middlewares)

        def call_next(idx: int, current_req: Request) -> Response:
            if idx >= len(middlewares):
                return self._dispatch_core(current_req, fallback_apps=fallback_apps)
            mw = middlewares[idx]
            return _coerce_response(
                mw(current_req, lambda r: call_next(idx + 1, r))
            )

        try:
            return call_next(0, req)
        except Exception as exc:
            return self._handle_exception(req, exc, fallback_apps=fallback_apps)

    def handle(
        self,
        method: str,
        path: str,
        headers: dict[str, str] | Headers | None = None,
        body: bytes = b"",
    ) -> Response:
        req = Request(method=method, path=path, headers=headers, body=body)
        return self._handle_request(req)
