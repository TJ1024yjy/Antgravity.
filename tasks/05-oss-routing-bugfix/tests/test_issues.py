from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import tempfile
import unittest

from miniweb import (
    HTTPException,
    Headers,
    MiniWeb,
    Response,
    negotiate_content_type,
    safe_join,
)


class AppError(Exception):
    pass


class SubAppError(AppError):
    pass


class TestIssues(unittest.TestCase):
    def test_issue_104_backtracking_regex_decoding_head_405(self):
        app = MiniWeb()

        @app.route("/users/me/settings")
        def me_settings(_req):
            return {"route": "me_settings"}

        @app.route("/users/{id}/profile")
        def user_profile(req):
            return {"route": "profile", "id": req.params["id"]}

        @app.route("/items/{id:\\d+}/detail")
        def item_num(req):
            return {"kind": "num", "id": req.params["id"]}

        @app.route("/items/{slug}/detail")
        def item_slug(req):
            return {"kind": "slug", "slug": req.params["slug"]}

        @app.route("/files/{path:*}")
        def files(req):
            return {"path": req.params["path"]}

        @app.route("/only-get", methods=["GET"])
        def only_get(_req):
            return Response("hello world", headers={"X-Custom": "1"})

        @app.route("/explicit-head", methods=["GET"])
        def exp_get(_req):
            return "get-body"

        @app.route("/explicit-head", methods=["HEAD"])
        def exp_head(_req):
            return Response("", headers={"X-Explicit": "yes"})

        # Backtracking static -> param
        r = app.handle("GET", "/users/me/profile")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json(), {"route": "profile", "id": "me"})

        # Regex vs plain param
        self.assertEqual(app.handle("GET", "/items/42/detail").json(), {"kind": "num", "id": "42"})
        self.assertEqual(
            app.handle("GET", "/items/abc/detail").json(), {"kind": "slug", "slug": "abc"}
        )

        # Percent decoding including %2F kept inside single segment
        r_dec = app.handle("GET", "/users/alice%20smith%2Fdev/profile")
        self.assertEqual(r_dec.status_code, 200)
        self.assertEqual(r_dec.json()["id"], "alice smith/dev")

        # Wildcard matching empty and nested paths
        self.assertEqual(app.handle("GET", "/files").json(), {"path": ""})
        self.assertEqual(app.handle("GET", "/files/a/b/c.txt").json(), {"path": "a/b/c.txt"})

        # HEAD fallback
        rh = app.handle("HEAD", "/only-get")
        self.assertEqual(rh.status_code, 200)
        self.assertEqual(rh.body, b"")
        self.assertEqual(rh.headers.get("x-custom"), "1")

        # Explicit HEAD
        rh2 = app.handle("HEAD", "/explicit-head")
        self.assertEqual(rh2.headers.get("x-explicit"), "yes")

        # 405 Allow header
        r405 = app.handle("POST", "/only-get")
        self.assertEqual(r405.status_code, 405)
        self.assertEqual(r405.headers.get("Allow"), "GET, HEAD")

    def test_issue_118_headers_and_onion_exceptions(self):
        h = Headers()
        h.add("Set-Cookie", "a=1")
        h.add("set-cookie", "b=2")
        self.assertEqual(h.get("SET-COOKIE"), "a=1")
        self.assertEqual(h.get_list("Set-Cookie"), ["a=1", "b=2"])
        self.assertEqual(len(h.items()), 2)
        h.set("Set-Cookie", "c=3")
        self.assertEqual(h.get_list("set-cookie"), ["c=3"])

        app = MiniWeb()
        trace = []

        @app.exception_handler(AppError)
        def handle_app(_req, exc):
            return Response(f"app:{exc}", status_code=400)

        @app.exception_handler(SubAppError)
        def handle_sub(_req, exc):
            return Response(f"sub:{exc}", status_code=422)

        @app.use
        def mw1(req, call_next):
            trace.append("mw1-in")
            try:
                resp = call_next(req)
            except HTTPException as exc:
                return Response(f"caught:{exc.status_code}", status_code=exc.status_code)
            trace.append("mw1-out")
            resp.headers.set("X-Request-Id", "req-99")
            return resp

        @app.use
        def mw2(req, call_next):
            trace.append("mw2-in")
            if req.path == "/mw-boom":
                raise HTTPException(403, "denied")
            resp = call_next(req)
            trace.append("mw2-out")
            resp.set_cookie("c1", "v1")
            resp.set_cookie("c2", "v2")
            return resp

        @app.route("/sub-err")
        def sub_err(_req):
            raise SubAppError("bad")

        @app.route("/unknown-err")
        def unknown_err(_req):
            raise RuntimeError("boom")

        r = app.handle("GET", "/sub-err")
        self.assertEqual(r.status_code, 422)
        self.assertEqual(r.text, "sub:bad")
        self.assertEqual(r.headers.get("X-Request-Id"), "req-99")
        self.assertEqual(len(r.headers.get_list("Set-Cookie")), 2)
        self.assertEqual(trace, ["mw1-in", "mw2-in", "mw2-out", "mw1-out"])

        # Outer middleware try/except catches inner middleware exception
        rc = app.handle("GET", "/mw-boom")
        self.assertEqual(rc.status_code, 403)
        self.assertEqual(rc.text, "caught:403")

        # Unknown exception becomes 500 and still passes outer middlewares
        ru = app.handle("GET", "/unknown-err")
        self.assertEqual(ru.status_code, 500)
        self.assertEqual(ru.headers.get("x-request-id"), "req-99")

    def test_issue_127_negotiation_and_nested_mounts(self):
        self.assertEqual(
            negotiate_content_type(
                "text/html;q=0.5, application/json; Q=0.9", ["text/html", "application/json"]
            ),
            "application/json",
        )
        self.assertEqual(
            negotiate_content_type(
                "text/html;q=0, */*;q=0.5", ["text/html", "application/xml"]
            ),
            "application/xml",
        )
        self.assertIsNone(negotiate_content_type("text/html;q=0", ["text/html"]))
        # Higher specificity beats lower specificity at equal q
        self.assertEqual(
            negotiate_content_type("text/*;q=0.8, text/plain;q=0.8", ["text/html", "text/plain"]),
            "text/plain",
        )

        # Nested mounts and middleware isolation
        root = MiniWeb()
        api = MiniWeb()
        v1 = MiniWeb()
        other = MiniWeb()

        @root.use
        def root_mw(req, call_next):
            resp = call_next(req)
            resp.headers.set("X-Root", "1")
            return resp

        @api.use
        def api_mw(req, call_next):
            resp = call_next(req)
            resp.headers.set("X-Api", "1")
            return resp

        @v1.use
        def v1_mw(req, call_next):
            resp = call_next(req)
            resp.headers.set("X-V1", "1")
            return resp

        @root.route("/apiv2")
        def apiv2(_req):
            return {"at": "root-apiv2"}

        @v1.route("/items/{id}")
        def v1_item(req):
            return {"id": req.params["id"], "root_path": req.root_path, "path": req.path}

        @other.route("/ping")
        def other_ping(_req):
            return {"at": "other"}

        api.mount("/v1", v1)
        root.mount("/api", api)
        root.mount("/other", other)

        # /apiv2 must NOT match /api mount
        r1 = root.handle("GET", "/apiv2")
        self.assertEqual(r1.status_code, 200)
        self.assertEqual(r1.json(), {"at": "root-apiv2"})
        self.assertEqual(r1.headers.get("X-Root"), "1")
        self.assertIsNone(r1.headers.get("X-Api"))
        self.assertIsNone(r1.headers.get("X-V1"))

        # Nested /api/v1/items/99
        r2 = root.handle("GET", "/api/v1/items/99")
        self.assertEqual(r2.status_code, 200)
        self.assertEqual(r2.json(), {"id": "99", "root_path": "/api/v1", "path": "/items/99"})
        self.assertEqual(r2.headers.get("X-Root"), "1")
        self.assertEqual(r2.headers.get("X-Api"), "1")
        self.assertEqual(r2.headers.get("X-V1"), "1")

        # Sibling mount unaffected by api/v1 middlewares
        r3 = root.handle("GET", "/other/ping")
        self.assertEqual(r3.status_code, 200)
        self.assertEqual(r3.headers.get("X-Root"), "1")
        self.assertIsNone(r3.headers.get("X-Api"))
        self.assertIsNone(r3.headers.get("X-V1"))

    def test_issue_139_traversal_and_state_isolation(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            p = safe_join(base, "sub/file.txt")
            self.assertEqual(p, (base / "sub" / "file.txt").resolve())
            for bad in ["../secret", "%2e%2e/secret", "%252e%252e%252fsecret", "a\\..\\b", "a\x00b", "/"]:
                with self.assertRaises(HTTPException):
                    safe_join(base, bad)

        app = MiniWeb()

        @app.route("/files/{path:*}")
        def files(req):
            return {"p": req.params["path"]}

        for bad_url in ["/files/../etc/passwd", "/files/%2e%2e/etc/passwd", "/files/%252e%252e/x"]:
            self.assertEqual(app.handle("GET", bad_url).status_code, 400)

        @app.use
        def state_mw(req, call_next):
            uid = req.headers.get("X-User")
            self.assertNotIn("user", req.state)
            req.state["user"] = uid
            return call_next(req)

        @app.route("/who")
        def who(req):
            return {"user": req.state["user"]}

        def hit(i: int):
            u = f"u-{i}"
            r = app.handle("GET", "/who", headers={"X-User": u})
            return r.json()["user"] == u

        with ThreadPoolExecutor(max_workers=16) as ex:
            self.assertTrue(all(ex.map(hit, range(200))))


if __name__ == "__main__":
    unittest.main()
