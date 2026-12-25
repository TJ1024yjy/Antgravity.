"""Comprehensive self-tests for Issues #104, #118, #127 and #139."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import tempfile
import threading
import unittest
from pathlib import Path

from miniweb import (
    HTTPException,
    Headers,
    JSONResponse,
    MiniWeb,
    Response,
    negotiate_content_type,
    safe_join,
)


class TestIssue104Routing(unittest.TestCase):
    def test_backtracking_and_regex_priority(self):
        app = MiniWeb()

        @app.route("/users/me/settings")
        def me_settings(_req):
            return {"who": "me-settings"}

        @app.route("/users/{id}/profile")
        def profile(req):
            return {"profile": req.params["id"]}

        @app.route("/items/{id:\\d+}/detail")
        def numeric(req):
            return {"kind": "regex", "id": req.params["id"]}

        @app.route("/items/{slug}/detail")
        def slugged(req):
            return {"kind": "plain", "slug": req.params["slug"]}

        @app.route("/files/{path:*}")
        def files(req):
            return {"path": req.params["path"]}

        @app.route("/files/special")
        def special(_req):
            return {"path": "static"}

        self.assertEqual(app.handle("GET", "/users/me/profile").json(), {"profile": "me"})
        self.assertEqual(app.handle("GET", "/users/me/settings").json(), {"who": "me-settings"})
        self.assertEqual(
            app.handle("GET", "/items/42/detail").json(), {"kind": "regex", "id": "42"}
        )
        self.assertEqual(
            app.handle("GET", "/items/abc/detail").json(), {"kind": "plain", "slug": "abc"}
        )
        self.assertEqual(app.handle("GET", "/files/special").json(), {"path": "static"})
        self.assertEqual(app.handle("GET", "/files/a/b/c").json(), {"path": "a/b/c"})
        self.assertEqual(app.handle("GET", "/files").json(), {"path": ""})

    def test_percent_decoding_and_encoded_slash(self):
        app = MiniWeb()

        @app.route("/users/{id}/profile")
        def profile(req):
            return {"id": req.params["id"]}

        self.assertEqual(
            app.handle("GET", "/users/alice%20smith/profile").json(), {"id": "alice smith"}
        )
        self.assertEqual(app.handle("GET", "/users/a%2Fb/profile").json(), {"id": "a/b"})
        self.assertEqual(app.handle("GET", "/users/%E4%B8%AD%E6%96%87/profile").json(), {"id": "中文"})

    def test_head_fallback_and_allow_header(self):
        app = MiniWeb()

        @app.route("/resource", methods=["GET", "POST"])
        def get_resource(_req):
            resp = Response("hello")
            resp.headers.set("X-Custom", "yes")
            return resp

        @app.route("/explicit", methods=["GET", "HEAD"])
        def explicit(req):
            return Response("body" if req.method == "GET" else "head-handler")

        head = app.handle("HEAD", "/resource")
        self.assertEqual(head.status_code, 200)
        self.assertEqual(head.body, b"")
        self.assertEqual(head.headers.get("X-Custom"), "yes")

        explicit_head = app.handle("HEAD", "/explicit")
        self.assertEqual(explicit_head.body, b"")

        not_allowed = app.handle("DELETE", "/resource")
        self.assertEqual(not_allowed.status_code, 405)
        self.assertEqual(not_allowed.headers.get("Allow"), "GET, HEAD, POST")


class TestIssue118HeadersAndMiddleware(unittest.TestCase):
    def test_multi_value_headers(self):
        h = Headers({"X-Trace": "a"})
        h.add("Set-Cookie", "a=1")
        h.add("set-cookie", "b=2")
        self.assertEqual(h.get("SET-COOKIE"), "a=1")
        self.assertEqual(h.get_list("Set-Cookie"), ["a=1", "b=2"])
        self.assertEqual(h.get("missing", "default"), "default")
        self.assertIn("X-TRACE", h)
        self.assertEqual(len(h.items()), 3)
        h.set("Set-Cookie", "c=3")
        self.assertEqual(h.get_list("set-cookie"), ["c=3"])

        app = MiniWeb()

        @app.route("/login")
        def login(_req):
            resp = Response("ok")
            resp.set_cookie("a", "1", http_only=True)
            resp.set_cookie("b", "2", secure=True)
            return resp

        cookies = app.handle("GET", "/login").headers.get_list("Set-Cookie")
        self.assertEqual(len(cookies), 2)
        self.assertIn("a=1", cookies[0])
        self.assertIn("b=2", cookies[1])

    def test_onion_with_exception_handler_and_catch(self):
        class BaseErr(Exception):
            pass

        class SpecificErr(BaseErr):
            pass

        app = MiniWeb()
        trace: list[str] = []

        @app.use
        def outer(req, call_next):
            trace.append("outer-in")
            resp = call_next(req)
            trace.append("outer-out")
            resp.headers.set("X-Outer", "done")
            return resp

        @app.use
        def inner(req, call_next):
            trace.append("inner-in")
            resp = call_next(req)
            trace.append("inner-out")
            return resp

        @app.exception_handler(BaseErr)
        def handle_base(_req, exc):
            return JSONResponse({"err": "base", "msg": str(exc)}, status_code=400)

        @app.exception_handler(SpecificErr)
        def handle_specific(_req, exc):
            return JSONResponse({"err": "specific", "msg": str(exc)}, status_code=422)

        @app.route("/specific")
        def raise_specific(_req):
            raise SpecificErr("boom")

        @app.route("/base")
        def raise_base(_req):
            raise BaseErr("plain")

        @app.route("/http")
        def raise_http(_req):
            raise HTTPException(418, "teapot")

        @app.route("/unknown")
        def raise_unknown(_req):
            raise RuntimeError("unexpected")

        @app.route("/caught")
        def caught(_req):
            raise SpecificErr("outer catches")

        resp = app.handle("GET", "/specific")
        self.assertEqual(resp.status_code, 422)
        self.assertEqual(resp.json()["err"], "specific")
        self.assertEqual(resp.headers.get("X-Outer"), "done")
        self.assertEqual(trace, ["outer-in", "inner-in", "inner-out", "outer-out"])

        trace.clear()
        self.assertEqual(app.handle("GET", "/base").status_code, 400)
        self.assertEqual(app.handle("GET", "/http").status_code, 418)
        self.assertEqual(app.handle("GET", "/unknown").status_code, 500)
        self.assertEqual(app.handle("GET", "/unknown").headers.get("X-Outer"), "done")

        # Outer middleware explicitly catching an exception raised by an inner
        # middleware returns its own response.
        catching_app = MiniWeb()
        seen = []

        @catching_app.use
        def catcher(req, call_next):
            try:
                return call_next(req)
            except SpecificErr:
                seen.append("caught")
                return Response("custom", status_code=409)

        @catching_app.use
        def raiser(_req, _call_next):
            raise SpecificErr("x")

        @catching_app.exception_handler(SpecificErr)
        def _handler(req, exc):
            return Response("framework", status_code=422)

        @catching_app.route("/boom")
        def boom(_req):
            return "ok"

        resp = catching_app.handle("GET", "/boom")
        self.assertEqual(resp.status_code, 409)
        self.assertEqual(resp.text, "custom")
        self.assertEqual(seen, ["caught"])

        # Middleware-raised exception is still converted by exception_handler.
        raising_mw = MiniWeb()

        @raising_mw.use
        def bad_mw(_req, _call_next):
            raise SpecificErr("from middleware")

        @raising_mw.exception_handler(SpecificErr)
        def handle_mw(_req, exc):
            return JSONResponse({"msg": str(exc)}, status_code=422)

        mw_resp = raising_mw.handle("GET", "/anything")
        self.assertEqual(mw_resp.status_code, 422)
        self.assertEqual(mw_resp.json()["msg"], "from middleware")


class TestIssue127NegotiationAndMount(unittest.TestCase):
    def test_content_negotiation(self):
        supported = ["text/html", "application/json", "application/xml"]
        self.assertEqual(negotiate_content_type(None, supported), "text/html")
        self.assertEqual(negotiate_content_type("", supported), "text/html")
        self.assertEqual(
            negotiate_content_type("Application/JSON; Q=0.8, text/html; q=0.2", supported),
            "application/json",
        )
        self.assertEqual(
            negotiate_content_type("text/*;q=0.9, application/json;q=0.5", supported),
            "text/html",
        )
        self.assertEqual(
            negotiate_content_type("*/*;q=0.1, application/xml;q=0.9", supported),
            "application/xml",
        )
        self.assertIsNone(negotiate_content_type("application/json;q=0", supported))
        self.assertIsNone(negotiate_content_type("text/csv", supported))
        self.assertEqual(
            negotiate_content_type("application/json;q=0.4, text/html;q=0.4", supported),
            "text/html",
        )
        self.assertEqual(
            negotiate_content_type("*/*;q=0.5, application/*;q=0.5", supported),
            "application/json",
        )

    def test_nested_mount_and_middleware_isolation(self):
        root = MiniWeb()
        api = MiniWeb()
        v1 = MiniWeb()
        sibling = MiniWeb()
        trace: list[str] = []

        @root.use
        def root_mw(req, call_next):
            trace.append("root-in")
            resp = call_next(req)
            trace.append("root-out")
            resp.headers.add("X-Layer", "root")
            return resp

        @api.use
        def api_mw(req, call_next):
            trace.append("api-in")
            resp = call_next(req)
            trace.append("api-out")
            resp.headers.add("X-Layer", "api")
            return resp

        @v1.use
        def v1_mw(req, call_next):
            trace.append("v1-in")
            resp = call_next(req)
            trace.append("v1-out")
            resp.headers.add("X-Layer", "v1")
            return resp

        @sibling.use
        def sibling_mw(req, call_next):
            trace.append("sibling-in")
            resp = call_next(req)
            trace.append("sibling-out")
            return resp

        @root.route("/ping")
        def ping(_req):
            return "pong"

        @root.route("/apiv2")
        def apiv2(_req):
            return "root-apiv2"

        @v1.route("/items/{id}")
        def item(req):
            return {"id": req.params["id"], "root_path": req.root_path}

        @v1.route("/")
        def index(req):
            return {"root_path": req.root_path}

        @sibling.route("/ping")
        def sibling_ping(req):
            return {"root_path": req.root_path}

        api.mount("/v1", v1)
        root.mount("/api", api)
        root.mount("/other", sibling)

        resp = root.handle("GET", "/api/v1/items/42")
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.json(), {"id": "42", "root_path": "/api/v1"})
        self.assertEqual(resp.headers.get_list("X-Layer"), ["v1", "api", "root"])
        self.assertEqual(
            trace, ["root-in", "api-in", "v1-in", "v1-out", "api-out", "root-out"]
        )

        self.assertEqual(root.handle("GET", "/api/v1").json(), {"root_path": "/api/v1"})
        self.assertEqual(root.handle("GET", "/apiv2").text, "root-apiv2")
        self.assertEqual(root.handle("GET", "/api/unknown").status_code, 404)

        trace.clear()
        parent_resp = root.handle("GET", "/ping")
        self.assertEqual(parent_resp.text, "pong")
        self.assertEqual(parent_resp.headers.get("X-Layer"), "root")
        self.assertEqual(trace, ["root-in", "root-out"])

        trace.clear()
        sibling_resp = root.handle("GET", "/other/ping")
        self.assertEqual(sibling_resp.json(), {"root_path": "/other"})
        self.assertEqual(trace, ["root-in", "sibling-in", "sibling-out", "root-out"])


class TestIssue139SecurityAndIsolation(unittest.TestCase):
    def test_safe_join_rejects_traversal(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td) / "files"
            base.mkdir()
            allowed = safe_join(base, "a/b.txt")
            self.assertEqual(allowed, base / "a" / "b.txt")

            attacks = [
                "../outside.txt",
                "../../etc/passwd",
                "a/../../outside.txt",
                "%2e%2e/outside.txt",
                "%2E%2E%2Foutside.txt",
                "%252e%252e%252foutside.txt",
                "..\\outside.txt",
                "a\\..\\..\\outside.txt",
                "/etc/passwd",
                "C:\\Windows\\win.ini",
            ]
            for attack in attacks:
                with self.assertRaises(HTTPException, msg=f"{attack!r} should be rejected"):
                    safe_join(base, attack)

    def test_wildcard_route_rejects_traversal(self):
        app = MiniWeb()

        @app.route("/files/{path:*}")
        def serve(req):
            return {"path": req.params["path"]}

        for attack in (
            "/files/../secret",
            "/files/%2e%2e/secret",
            "/files/%2E%2E%2Fsecret",
            "/files/a/../../secret",
        ):
            resp = app.handle("GET", attack)
            self.assertIn(resp.status_code, (400, 403, 404), attack)

    def test_concurrent_state_isolation(self):
        app = MiniWeb()
        barrier = threading.Barrier(32)
        errors: list[str] = []
        use_barrier = {"active": True}

        @app.route("/user/{name}")
        def handler(req):
            req.state["user"] = req.params["name"]
            if use_barrier["active"]:
                barrier.wait(timeout=10)
            if req.state.get("user") != req.params["name"]:
                errors.append(f"leaked: {req.state.get('user')} vs {req.params['name']}")
            return {"user": req.state["user"]}

        def call(name):
            return app.handle("GET", f"/user/{name}").json()

        with ThreadPoolExecutor(max_workers=32) as pool:
            results = list(pool.map(call, [f"u{i}" for i in range(32)]))
        use_barrier["active"] = False
        self.assertEqual(errors, [])
        self.assertEqual([r["user"] for r in results], [f"u{i}" for i in range(32)])

        r1 = app.handle("GET", "/user/alice")
        r2 = app.handle("GET", "/user/bob")
        self.assertEqual(r1.json()["user"], "alice")
        self.assertEqual(r2.json()["user"], "bob")


if __name__ == "__main__":
    unittest.main()
