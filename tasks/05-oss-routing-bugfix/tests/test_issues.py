"""Additive regression tests for Issues #104 / #118 / #127 / #139."""
from __future__ import annotations

import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from miniweb import (
    HTTPException,
    Headers,
    JSONResponse,
    MiniWeb,
    Request,
    Response,
    negotiate_content_type,
    safe_join,
)


class TestIssue104Routing(unittest.TestCase):
    def test_backtracking_static_to_param(self):
        app = MiniWeb()

        @app.route("/users/me/settings")
        def me_settings(_req):
            return {"page": "settings"}

        @app.route("/users/{id}/profile")
        def profile(req):
            return {"id": req.params["id"]}

        r = app.handle("GET", "/users/me/profile")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json(), {"id": "me"})
        r = app.handle("GET", "/users/me/settings")
        self.assertEqual(r.json(), {"page": "settings"})
        r = app.handle("GET", "/users/42/profile")
        self.assertEqual(r.json(), {"id": "42"})

    def test_regex_vs_plain_param_priority(self):
        app = MiniWeb()

        @app.route("/items/{id:\\d+}/detail")
        def numeric(req):
            return {"kind": "num", "id": req.params["id"]}

        @app.route("/items/{slug}/detail")
        def slug(req):
            return {"kind": "slug", "slug": req.params["slug"]}

        self.assertEqual(app.handle("GET", "/items/42/detail").json(), {"kind": "num", "id": "42"})
        self.assertEqual(app.handle("GET", "/items/abc/detail").json(), {"kind": "slug", "slug": "abc"})

    def test_regex_backtrack_when_deeper_fails(self):
        app = MiniWeb()

        @app.route("/x/{id:\\d+}/a")
        def ra(req):
            return {"r": "a"}

        @app.route("/x/{id:\\d+}/b")
        def rb(req):
            return {"r": "b"}

        @app.route("/x/{slug}/b")
        def sb(req):
            return {"r": "slug-b", "slug": req.params["slug"]}

        self.assertEqual(app.handle("GET", "/x/9/b").json(), {"r": "b"})
        self.assertEqual(app.handle("GET", "/x/zz/b").json(), {"r": "slug-b", "slug": "zz"})
        self.assertEqual(app.handle("GET", "/x/9/c").status_code, 404)

    def test_wildcard_priority_and_multi_segment(self):
        app = MiniWeb()

        @app.route("/files/{path:*}")
        def files(req):
            return {"path": req.params["path"]}

        @app.route("/files/readme.txt")
        def readme(_req):
            return {"path": "STATIC"}

        @app.route("/files/{name}/meta")
        def meta(req):
            return {"meta": req.params["name"]}

        self.assertEqual(app.handle("GET", "/files/readme.txt").json(), {"path": "STATIC"})
        self.assertEqual(app.handle("GET", "/files/a/meta").json(), {"meta": "a"})
        self.assertEqual(app.handle("GET", "/files/a/b/c.txt").json(), {"path": "a/b/c.txt"})
        self.assertEqual(app.handle("GET", "/files").json(), {"path": ""})
        self.assertEqual(app.handle("GET", "/files/").json(), {"path": ""})

    def test_percent_decoding(self):
        app = MiniWeb()

        @app.route("/users/{id}/profile")
        def profile(req):
            return {"id": req.params["id"]}

        self.assertEqual(app.handle("GET", "/users/alice%20smith/profile").json(), {"id": "alice smith"})
        self.assertEqual(app.handle("GET", "/users/a%2Fb/profile").json(), {"id": "a/b"})

    def test_head_fallback_and_explicit_head(self):
        app = MiniWeb()

        @app.route("/page")
        def page(_req):
            resp = Response("hello body", status_code=203)
            resp.headers.set("X-Custom", "keep")
            return resp

        r = app.handle("HEAD", "/page")
        self.assertEqual(r.status_code, 203)
        self.assertEqual(r.body, b"")
        self.assertEqual(r.headers.get("x-custom"), "keep")

        @app.route("/explicit", methods=["GET", "HEAD"])
        def explicit(_req):
            return Response("x")

        r = app.handle("HEAD", "/explicit")
        self.assertEqual(r.status_code, 200)

    def test_405_allow_header(self):
        app = MiniWeb()

        @app.route("/res", methods=["POST", "GET"])
        def res(_req):
            return "ok"

        r = app.handle("DELETE", "/res")
        self.assertEqual(r.status_code, 405)
        self.assertEqual(r.headers.get("Allow"), "GET, HEAD, POST")
        r = app.handle("PUT", "/res")
        self.assertEqual(r.status_code, 405)
        self.assertEqual(r.headers.get("allow"), "GET, HEAD, POST")


class TestIssue118MiddlewareHeaders(unittest.TestCase):
    def test_headers_multivalue_case_insensitive(self):
        h = Headers()
        h.add("Set-Cookie", "a=1")
        h.add("set-cookie", "b=2")
        h.add("X-One", "1")
        self.assertEqual(h.get_list("SET-COOKIE"), ["a=1", "b=2"])
        self.assertEqual(h.get("set-cookie"), "a=1")
        self.assertEqual(len(h.items()), 3)
        h.set("Set-Cookie", "c=3")
        self.assertEqual(h.get_list("set-cookie"), ["c=3"])
        self.assertIsNone(h.get("missing"))
        self.assertEqual(h.get("missing", "d"), "d")
        self.assertIn("X-ONE", h)

    def test_multiple_cookies_preserved(self):
        app = MiniWeb()

        @app.route("/login")
        def login(_req):
            resp = Response("ok")
            resp.set_cookie("session", "abc", http_only=True)
            resp.set_cookie("csrf", "xyz", secure=True, same_site="Lax")
            return resp

        resp = app.handle("GET", "/login")
        cookies = resp.headers.get_list("set-cookie")
        self.assertEqual(len(cookies), 2)
        self.assertIn("session=abc", cookies[0])
        self.assertIn("HttpOnly", cookies[0])
        self.assertIn("csrf=xyz", cookies[1])
        self.assertIn("SameSite=Lax", cookies[1])

    def test_outer_middleware_sees_error_response(self):
        app = MiniWeb()
        trace = []

        @app.use
        def outer(req, call_next):
            trace.append("outer-in")
            try:
                resp = call_next(req)
            finally:
                trace.append("outer-finally")
            resp.headers.set("X-Request-Id", "rid-1")
            trace.append("outer-out")
            return resp

        @app.use
        def inner(req, call_next):
            trace.append("inner-in")
            resp = call_next(req)
            trace.append("inner-out")
            return resp

        @app.route("/boom")
        def boom(_req):
            raise HTTPException(418, "teapot")

        resp = app.handle("GET", "/boom")
        self.assertEqual(resp.status_code, 418)
        self.assertEqual(resp.headers.get("x-request-id"), "rid-1")
        self.assertEqual(trace, ["outer-in", "inner-in", "inner-out", "outer-finally", "outer-out"])

    def test_exception_handler_subclass_specificity(self):
        app = MiniWeb()

        class AppError(Exception):
            pass

        class NotFoundError(AppError):
            pass

        @app.exception_handler(AppError)
        def general(_req, exc):
            return JSONResponse({"kind": "general"}, status_code=500)

        @app.exception_handler(NotFoundError)
        def specific(_req, exc):
            return JSONResponse({"kind": "specific"}, status_code=404)

        @app.route("/nf")
        def nf(_req):
            raise NotFoundError("gone")

        @app.route("/ge")
        def ge(_req):
            raise AppError("bad")

        @app.use
        def tag(req, call_next):
            resp = call_next(req)
            resp.headers.set("X-Seen", "1")
            return resp

        r = app.handle("GET", "/nf")
        self.assertEqual((r.status_code, r.json()["kind"]), (404, "specific"))
        self.assertEqual(r.headers.get("x-seen"), "1")
        r = app.handle("GET", "/ge")
        self.assertEqual((r.status_code, r.json()["kind"]), (500, "general"))

    def test_middleware_own_except_and_raise(self):
        app = MiniWeb()

        @app.use
        def catcher(req, call_next):
            try:
                return call_next(req)
            except HTTPException as exc:
                return JSONResponse({"caught": exc.detail}, status_code=200)

        @app.route("/inner-raise")
        def inner_raise(_req):
            raise HTTPException(400, "from-handler")

        # Handler exceptions are converted at the core, so the middleware's
        # own except is only for middleware-raised exceptions.
        r = app.handle("GET", "/inner-raise")
        self.assertEqual(r.status_code, 400)

        app2 = MiniWeb()

        @app2.use
        def raiser(req, call_next):
            raise HTTPException(403, "mw-denied")

        @app2.route("/x")
        def x(_req):
            return "ok"

        r = app2.handle("GET", "/x")
        self.assertEqual(r.status_code, 403)
        self.assertEqual(r.json()["detail"], "mw-denied")

        app3 = MiniWeb()

        @app3.use
        def outer_catch(req, call_next):
            try:
                return call_next(req)
            except HTTPException as exc:
                return JSONResponse({"outer-caught": exc.detail}, status_code=200)

        @app3.use
        def inner_raise_mw(req, call_next):
            raise HTTPException(409, "inner-mw")

        @app3.route("/y")
        def y(_req):
            return "ok"

        r = app3.handle("GET", "/y")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json()["outer-caught"], "inner-mw")

    def test_unknown_exception_500_and_outer_post(self):
        app = MiniWeb()

        @app.use
        def tag(req, call_next):
            resp = call_next(req)
            resp.headers.set("X-After", "yes")
            return resp

        @app.route("/crash")
        def crash(_req):
            raise RuntimeError("unexpected")

        r = app.handle("GET", "/crash")
        self.assertEqual(r.status_code, 500)
        self.assertEqual(r.headers.get("x-after"), "yes")


class TestIssue127NegotiationMounts(unittest.TestCase):
    def test_negotiation_q_and_specificity(self):
        sup = ["text/html", "application/json"]
        self.assertEqual(negotiate_content_type("application/json;q=0.8, text/html;q=0.9", sup), "text/html")
        # only json listed and explicitly rejected -> nothing acceptable
        self.assertIsNone(negotiate_content_type("application/json;q=0", sup))
        self.assertEqual(negotiate_content_type("application/json;q=0, */*;q=0.5", sup), "text/html")
        self.assertEqual(negotiate_content_type("text/*;q=0.5, application/json;q=0.6", sup), "application/json")
        # exact match beats wildcard even with lower q? No: score is q of most
        # specific item; exact q=0.2 vs */* q=0.9 -> json score 0.2, html 0.9.
        self.assertEqual(negotiate_content_type("application/json;q=0.2, */*;q=0.9", sup), "text/html")
        # same q: higher specificity wins
        self.assertEqual(negotiate_content_type("text/*;q=0.8, application/json;q=0.8", sup), "application/json")
        # same q & specificity: supported order wins
        self.assertEqual(negotiate_content_type("*/*", sup), "text/html")
        self.assertEqual(negotiate_content_type("Application/JSON; Q=0.8", sup), "application/json")
        self.assertIsNone(negotiate_content_type("text/html;q=0, application/json;q=0", sup))
        self.assertIsNone(negotiate_content_type("image/png", sup))
        self.assertEqual(negotiate_content_type(None, sup), "text/html")
        self.assertEqual(negotiate_content_type("", sup), "text/html")
        self.assertIsNone(negotiate_content_type("*/*", []))
        # q=0 on exact rejects even if */* allows
        self.assertIsNone(negotiate_content_type("text/html;q=0", ["text/html"]))

    def test_nested_mounts_and_root_path(self):
        root = MiniWeb()
        api = MiniWeb()
        v1 = MiniWeb()

        @v1.route("/items/{id}")
        def item(req):
            return {"id": req.params["id"], "root_path": req.root_path, "path": req.path}

        @v1.route("/")
        def v1_root(req):
            return {"root_path": req.root_path, "path": req.path}

        api.mount("/v1", v1)
        root.mount("/api", api)

        r = root.handle("GET", "/api/v1/items/42")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json(), {"id": "42", "root_path": "/api/v1", "path": "/items/42"})
        r = root.handle("GET", "/api/v1")
        self.assertEqual(r.json()["root_path"], "/api/v1")
        self.assertEqual(r.json()["path"], "/")
        # segment boundary: /apiv2 must NOT match mount /api
        self.assertEqual(root.handle("GET", "/apiv2/items/42").status_code, 404)

    def test_middleware_isolation_and_wrapping(self):
        root = MiniWeb()
        sub = MiniWeb()
        sibling = MiniWeb()
        trace = []

        @root.use
        def parent_mw(req, call_next):
            trace.append("parent-in")
            resp = call_next(req)
            trace.append("parent-out")
            resp.headers.set("X-Parent", "1")
            return resp

        @sub.use
        def sub_mw(req, call_next):
            trace.append("sub-in")
            resp = call_next(req)
            trace.append("sub-out")
            resp.headers.set("X-Sub", "1")
            return resp

        @sibling.use
        def sibling_mw(req, call_next):
            resp = call_next(req)
            resp.headers.set("X-Sibling", "1")
            return resp

        @sub.route("/hello")
        def hello(_req):
            trace.append("sub-handler")
            return "sub"

        @sibling.route("/hello")
        def sib_hello(_req):
            return "sibling"

        @root.route("/plain")
        def plain(_req):
            return "plain"

        root.mount("/api", sub)
        root.mount("/other", sibling)

        r = root.handle("GET", "/api/hello")
        self.assertEqual(trace, ["parent-in", "sub-in", "sub-handler", "sub-out", "parent-out"])
        self.assertEqual(r.headers.get("x-parent"), "1")
        self.assertEqual(r.headers.get("x-sub"), "1")
        self.assertIsNone(r.headers.get("x-sibling"))

        r = root.handle("GET", "/plain")
        self.assertEqual(r.headers.get("x-parent"), "1")
        self.assertIsNone(r.headers.get("x-sub"))
        self.assertIsNone(r.headers.get("x-sibling"))

        r = root.handle("GET", "/other/hello")
        self.assertEqual(r.headers.get("x-sibling"), "1")
        self.assertIsNone(r.headers.get("x-sub"))

    def test_sub_error_converted_parent_handler_and_middleware(self):
        root = MiniWeb()
        sub = MiniWeb()

        @root.exception_handler(HTTPException)
        def conv(_req, exc):
            return JSONResponse({"converted": exc.detail}, status_code=exc.status_code)

        @root.use
        def tag(req, call_next):
            resp = call_next(req)
            resp.headers.set("X-Root", "1")
            return resp

        @sub.route("/err")
        def err(_req):
            raise HTTPException(409, "sub-conflict")

        root.mount("/api", sub)
        r = root.handle("GET", "/api/err")
        self.assertEqual(r.status_code, 409)
        self.assertEqual(r.json()["converted"], "sub-conflict")
        self.assertEqual(r.headers.get("x-root"), "1")


class TestIssue139SecurityState(unittest.TestCase):
    def test_safe_join_traversal(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            (base / "ok.txt").write_text("x")
            self.assertEqual(safe_join(base, "ok.txt"), base / "ok.txt")
            self.assertEqual(safe_join(base, "/ok.txt"), base / "ok.txt")
            self.assertEqual(safe_join(base, "sub/../ok.txt".replace("sub/../", "")), base / "ok.txt")
            for bad in [
                "../secret",
                "a/../../secret",
                "%2e%2e/secret",
                "%2E%2E%2Fsecret",
                "%252e%252e%252fsecret",
                "..%2fsecret",
                "..\\secret",
                "a\\..\\..\\secret",
                "/../secret",
                "",
                "a\x00b",
            ]:
                with self.assertRaises(HTTPException, msg=bad):
                    safe_join(base, bad)

    def test_wildcard_traversal_blocked_via_safe_join(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            (base / "public.txt").write_text("ok")
            app = MiniWeb()

            @app.route("/files/{path:*}")
            def files(req):
                p = safe_join(base, req.params["path"])
                return Response(p.read_text())

            self.assertEqual(app.handle("GET", "/files/public.txt").text, "ok")
            r = app.handle("GET", "/files/%2e%2e/secret")
            self.assertEqual(r.status_code, 400)
            r = app.handle("GET", "/files/a/../../secret")
            self.assertEqual(r.status_code, 400)

    def test_request_state_isolation_concurrent(self):
        app = MiniWeb()
        seen = []
        lock = threading.Lock()

        @app.route("/who/{name}")
        def who(req):
            req.state["user"] = req.params["name"]
            # give other threads a chance to interleave
            for _ in range(50):
                pass
            with lock:
                seen.append((req.params["name"], req.state.get("user"), dict(req.state)))
            return {"user": req.state["user"]}

        def call(i):
            name = f"user-{i}"
            r = app.handle("GET", f"/who/{name}")
            return r.json()["user"] == name

        with ThreadPoolExecutor(max_workers=16) as pool:
            results = list(pool.map(call, range(200)))
        self.assertTrue(all(results))
        for name, user, state in seen:
            self.assertEqual(name, user)
            self.assertEqual(state, {"user": name})

    def test_request_defaults_not_shared(self):
        r1 = Request("GET", "/a")
        r2 = Request("GET", "/b")
        r1.state["x"] = 1
        r1.params["p"] = "v"
        self.assertEqual(r2.state, {})
        self.assertEqual(r2.params, {})


if __name__ == "__main__":
    unittest.main()