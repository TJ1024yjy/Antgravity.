from concurrent.futures import ThreadPoolExecutor
import tempfile
from pathlib import Path
import unittest

from miniweb import HTTPException, JSONResponse, MiniWeb, Response, negotiate_content_type
from miniweb.security import safe_join


class CustomDomainError(Exception):
    pass


class SubDomainError(CustomDomainError):
    pass


class TestMiniWebComprehensiveIssues(unittest.TestCase):
    def test_issue_104_priority_backtracking_percent_decoding_head_and_405(self):
        app = MiniWeb()

        @app.route("/users/me/settings")
        def me_settings(_req):
            return {"route": "static_me_settings"}

        @app.route("/users/{id}/profile")
        def user_profile(req):
            return {"route": "param_profile", "id": req.params["id"]}

        @app.route("/items/{id:\\d+}/detail")
        def item_numeric(req):
            return {"route": "regex_item", "id": req.params["id"]}

        @app.route("/items/{slug}/detail", methods=["GET", "POST"])
        def item_slug(req):
            return {"route": "slug_item", "slug": req.params["slug"]}

        @app.route("/files/{path:*}")
        def serve_wildcard(req):
            return {"wildcard": req.params["path"]}

        # Backtracking from static /users/me/... to /users/{id}/profile
        r_bt = app.handle("GET", "/users/me/profile")
        self.assertEqual(r_bt.status_code, 200)
        self.assertEqual(r_bt.json(), {"route": "param_profile", "id": "me"})

        # Regex vs plain param priority & backtracking
        r_num = app.handle("GET", "/items/42/detail")
        self.assertEqual(r_num.json(), {"route": "regex_item", "id": "42"})
        r_slug = app.handle("GET", "/items/abc/detail")
        self.assertEqual(r_slug.json(), {"route": "slug_item", "slug": "abc"})

        # POST on /items/42/detail: regex node only supports GET, backtracks to slug node supporting POST
        r_post_bt = app.handle("POST", "/items/42/detail")
        self.assertEqual(r_post_bt.status_code, 200)
        self.assertEqual(r_post_bt.json(), {"route": "slug_item", "slug": "42"})

        # Percent-decoding including %20 and single-segment %2F without splitting
        r_enc = app.handle("GET", "/users/alice%20smith%2Fjr/profile")
        self.assertEqual(r_enc.status_code, 200)
        self.assertEqual(r_enc.json()["id"], "alice smith/jr")

        # Wildcard empty & multi-segment
        self.assertEqual(app.handle("GET", "/files").json(), {"wildcard": ""})
        self.assertEqual(app.handle("GET", "/files/a/b/c.txt").json(), {"wildcard": "a/b/c.txt"})

        # HEAD fallback preserves headers and status, clears body
        r_head = app.handle("HEAD", "/users/bob/profile")
        self.assertEqual(r_head.status_code, 200)
        self.assertEqual(r_head.body, b"")
        self.assertIn("application/json", r_head.headers.get("content-type", ""))

        # 405 Method Not Allowed with sorted Allow including HEAD
        r_405 = app.handle("DELETE", "/items/42/detail")
        self.assertEqual(r_405.status_code, 405)
        self.assertEqual(r_405.headers.get("Allow"), "GET, HEAD, POST")

    def test_issue_118_multivalue_cookies_and_onion_exception_handling(self):
        app = MiniWeb()
        events = []

        @app.use
        def outer_mw(req, call_next):
            events.append("outer-enter")
            resp = call_next(req)
            events.append("outer-exit")
            resp.headers.add("X-Request-Id", "req-999")
            return resp

        @app.use
        def catching_mw(req, call_next):
            if req.headers.get("X-Catch-Inner") == "1":
                try:
                    return call_next(req)
                except KeyError:
                    return JSONResponse({"caught_by": "catching_mw"}, status_code=400)
            return call_next(req)

        @app.use
        def inner_mw(req, call_next):
            if req.path == "/mw-keyerror":
                raise KeyError("from_inner_mw")
            if req.path == "/mw-http-exc":
                raise HTTPException(401, "unauthorized_in_mw")
            return call_next(req)

        @app.exception_handler(CustomDomainError)
        def handle_base(_req, _exc):
            return JSONResponse({"err": "base"}, status_code=400)

        @app.exception_handler(SubDomainError)
        def handle_sub(_req, _exc):
            return JSONResponse({"err": "sub"}, status_code=422)

        @app.route("/cookies")
        def set_multi_cookies(_req):
            resp = Response("cookies-ok")
            resp.set_cookie("a", "1", http_only=True)
            resp.set_cookie("b", "2", secure=True, same_site="Lax")
            return resp

        @app.route("/sub-err")
        def raise_sub(_req):
            raise SubDomainError("specific")

        # Multi-cookie preservation
        rc = app.handle("GET", "/cookies")
        cookies = rc.headers.get_list("SET-COOKIE")
        self.assertEqual(len(cookies), 2)
        self.assertIn("a=1", cookies[0])
        self.assertIn("b=2", cookies[1])
        self.assertEqual(len([ pair for pair in rc.headers.items() if pair[0].lower() == "set-cookie" ]), 2)

        # Handler exception converted inside onion so outer_mw still runs exit & adds X-Request-Id!
        events.clear()
        re = app.handle("GET", "/sub-err")
        self.assertEqual(re.status_code, 422)
        self.assertEqual(re.json(), {"err": "sub"})
        self.assertEqual(re.headers.get("x-request-id"), "req-999")
        self.assertEqual(events, ["outer-enter", "outer-exit"])

        # Outer middleware explicitly catching inner middleware exception
        rk = app.handle("GET", "/mw-keyerror", headers={"X-Catch-Inner": "1"})
        self.assertEqual(rk.status_code, 400)
        self.assertEqual(rk.json(), {"caught_by": "catching_mw"})
        self.assertEqual(rk.headers.get("x-request-id"), "req-999")

        # Uncaught middleware HTTPException handled safely without leaking raw exception
        rm = app.handle("GET", "/mw-http-exc")
        self.assertEqual(rm.status_code, 401)

    def test_issue_127_rfc_accept_negotiation_and_nested_mounts(self):
        supported = ["text/html", "application/json", "text/plain"]
        self.assertEqual(
            negotiate_content_type("text/*;q=0.8, application/json;q=0.9", supported),
            "application/json",
        )
        # q=0 explicit rejection
        self.assertEqual(
            negotiate_content_type("text/html;q=0, */*;q=0.5", supported),
            "application/json",
        )
        # Specificity tie-breaker on equal q
        self.assertEqual(
            negotiate_content_type("*/*;q=0.8, text/*;q=0.8, text/plain;q=0.8", supported),
            "text/plain",
        )
        # All rejected -> None
        self.assertIsNone(negotiate_content_type("application/xml;q=1.0, */*;q=0", supported))

        # Nested mount isolation & segment boundary check
        root = MiniWeb()
        api = MiniWeb()
        v1 = MiniWeb()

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

        @v1.route("/")
        def v1_index(req):
            return {"root_path": req.root_path, "path": req.path}

        @v1.route("/items/{id}")
        def v1_item(req):
            return {"root_path": req.root_path, "path": req.path, "id": req.params["id"]}

        @root.route("/apiv2")
        def apiv2(_req):
            return {"apiv2": True}

        api.mount("/v1", v1)
        root.mount("/api", api)

        # /apiv2 must NOT match /api mount, and must NOT run api_mw!
        r_boundary = root.handle("GET", "/apiv2")
        self.assertEqual(r_boundary.status_code, 200)
        self.assertEqual(r_boundary.headers.get("X-Root"), "1")
        self.assertIsNone(r_boundary.headers.get("X-Api"))

        r_nested = root.handle("GET", "/api/v1/items/99")
        self.assertEqual(r_nested.status_code, 200)
        self.assertEqual(r_nested.json(), {"root_path": "/api/v1", "path": "/items/99", "id": "99"})
        self.assertEqual(r_nested.headers.get("X-Root"), "1")
        self.assertEqual(r_nested.headers.get("X-Api"), "1")

        r_exact = root.handle("GET", "/api/v1")
        self.assertEqual(r_exact.status_code, 200)
        self.assertEqual(r_exact.json(), {"root_path": "/api/v1", "path": "/"})

    def test_issue_139_path_traversal_and_concurrent_state_isolation(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            sub = base / "docs"
            sub.mkdir()
            target = sub / "guide.txt"
            target.write_text("hello", encoding="utf-8")

            joined = safe_join(base, "docs/guide.txt")
            self.assertEqual(joined.resolve(), target.resolve())

            for attack in [
                "../secret.txt",
                "docs/../../secret.txt",
                "%2e%2e/secret.txt",
                "%252e%252e%252fsecret.txt",
                "..\\secret.txt",
                "%5c..%5csecret.txt",
                "docs/guide.txt\x00.png",
            ]:
                with self.assertRaises(HTTPException):
                    safe_join(base, attack)

        app = MiniWeb()

        @app.use
        def auth_mw(req, call_next):
            user = req.headers.get("X-User")
            if user:
                req.state["user"] = user
            return call_next(req)

        @app.route("/static/{path:*}")
        def static_route(req):
            return {"path": req.params["path"]}

        @app.route("/whoami/{slot}")
        def whoami(req):
            return {"user": req.state.get("user"), "slot": req.params["slot"]}

        # Request path traversal blocked with 400
        self.assertEqual(app.handle("GET", "/static/../etc/passwd").status_code, 400)
        self.assertEqual(app.handle("GET", "/static/%2e%2e/etc/passwd").status_code, 400)

        # High-concurrency state & params isolation
        def worker(i: int):
            headers = {"X-User": f"user-{i}"} if i % 2 == 0 else {}
            resp = app.handle("GET", f"/whoami/{i}", headers=headers)
            expected_user = f"user-{i}" if i % 2 == 0 else None
            self.assertEqual(resp.status_code, 200)
            self.assertEqual(resp.json(), {"user": expected_user, "slot": str(i)})

        with ThreadPoolExecutor(max_workers=16) as pool:
            list(pool.map(worker, range(200)))


if __name__ == "__main__":
    unittest.main()
