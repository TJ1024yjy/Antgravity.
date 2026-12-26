from __future__ import annotations

import os
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest import mock

from miniweb import (
    HTTPException,
    Headers,
    JSONResponse,
    MiniWeb,
    Request,
    Response,
    TextResponse,
    negotiate_content_type,
    safe_join,
)


class TestIssue104Routing(unittest.TestCase):
    def test_backtracking_static_to_param(self):
        app = MiniWeb()

        @app.route("/users/me/settings")
        def me_settings(_req):
            return {"route": "me_settings"}

        @app.route("/users/{id}/profile")
        def user_profile(req):
            return {"route": "user_profile", "id": req.params["id"]}

        r1 = app.handle("GET", "/users/me/settings")
        self.assertEqual(r1.status_code, 200)
        self.assertEqual(r1.json(), {"route": "me_settings"})

        # Must backtrack from static "me" to "{id}"
        r2 = app.handle("GET", "/users/me/profile")
        self.assertEqual(r2.status_code, 200)
        self.assertEqual(r2.json(), {"route": "user_profile", "id": "me"})

        r3 = app.handle("GET", "/users/42/profile")
        self.assertEqual(r3.status_code, 200)
        self.assertEqual(r3.json(), {"route": "user_profile", "id": "42"})

        r4 = app.handle("GET", "/users/me/unknown")
        self.assertEqual(r4.status_code, 404)

    def test_priority_static_gt_regex_gt_param_gt_wildcard_registration_order_independent(self):
        app = MiniWeb()

        # Deliberately register in reverse priority order: wildcard -> param -> regex -> static
        @app.route("/items/{rest:*}")
        def catch_all(req):
            return {"kind": "wildcard", "rest": req.params["rest"]}

        @app.route("/items/{slug}/detail")
        def by_slug(req):
            return {"kind": "param", "slug": req.params["slug"]}

        @app.route("/items/{id:\\d+}/detail")
        def by_id(req):
            return {"kind": "regex", "id": req.params["id"]}

        @app.route("/items/42/detail")
        def special_42(_req):
            return {"kind": "static"}

        self.assertEqual(app.handle("GET", "/items/42/detail").json(), {"kind": "static"})
        self.assertEqual(
            app.handle("GET", "/items/99/detail").json(),
            {"kind": "regex", "id": "99"},
        )
        self.assertEqual(
            app.handle("GET", "/items/abc/detail").json(),
            {"kind": "param", "slug": "abc"},
        )
        self.assertEqual(
            app.handle("GET", "/items/42/other/deep").json(),
            {"kind": "wildcard", "rest": "42/other/deep"},
        )
        self.assertEqual(
            app.handle("GET", "/items").json(),
            {"kind": "wildcard", "rest": ""},
        )
        self.assertEqual(
            app.handle("GET", "/items/").json(),
            {"kind": "wildcard", "rest": ""},
        )

    def test_deep_backtracking_across_regex_param_wildcard(self):
        app = MiniWeb()

        @app.route("/a/{num:\\d+}/only-num")
        def only_num(req):
            return {"branch": "num", "params": req.params}

        @app.route("/a/{hex:[0-9a-f]+}/only-hex")
        def only_hex(req):
            return {"branch": "hex", "params": req.params}

        @app.route("/a/{slug}/only-slug")
        def only_slug(req):
            return {"branch": "slug", "params": req.params}

        @app.route("/a/{rest:*}")
        def wildcard(req):
            return {"branch": "wildcard", "params": req.params}

        # "42" matches \d+, fails "only-hex", backtracks to hex regex
        r1 = app.handle("GET", "/a/42/only-hex")
        self.assertEqual(r1.status_code, 200)
        self.assertEqual(r1.json(), {"branch": "hex", "params": {"hex": "42"}})

        # "42" fails both regex subtrees, backtracks to plain param without leaking stale params
        r2 = app.handle("GET", "/a/42/only-slug")
        self.assertEqual(r2.status_code, 200)
        self.assertEqual(r2.json(), {"branch": "slug", "params": {"slug": "42"}})

        # Backtracks all the way to wildcard
        r3 = app.handle("GET", "/a/42/unmatched")
        self.assertEqual(r3.status_code, 200)
        self.assertEqual(r3.json(), {"branch": "wildcard", "params": {"rest": "42/unmatched"}})

    def test_regex_with_quantifier_braces_and_fullmatch(self):
        app = MiniWeb()

        @app.route("/archive/{year:\\d{4}}/{month:\\d{2}}")
        def archive(req):
            return {"year": req.params["year"], "month": req.params["month"]}

        @app.route("/tag/{name:(?:alpha|beta)}")
        def tag(req):
            return {"tag": req.params["name"]}

        self.assertEqual(
            app.handle("GET", "/archive/2026/05").json(),
            {"year": "2026", "month": "05"},
        )
        self.assertEqual(app.handle("GET", "/archive/20265/05").status_code, 404)
        self.assertEqual(app.handle("GET", "/archive/2026%0A/05").status_code, 404)
        self.assertEqual(app.handle("GET", "/tag/alpha").json(), {"tag": "alpha"})
        self.assertEqual(app.handle("GET", "/tag/gamma").status_code, 404)

    def test_different_param_names_at_same_level(self):
        app = MiniWeb()

        @app.route("/users/{user_id}/posts")
        def posts(req):
            return {"user_id": req.params["user_id"]}

        @app.route("/users/{id}/comments")
        def comments(req):
            return {"id": req.params["id"]}

        self.assertEqual(app.handle("GET", "/users/10/posts").json(), {"user_id": "10"})
        self.assertEqual(app.handle("GET", "/users/10/comments").json(), {"id": "10"})

    def test_wildcard_exact_vs_root_and_static_priority(self):
        app = MiniWeb()

        @app.route("/files")
        def list_files(_req):
            return {"kind": "index"}

        @app.route("/files/special")
        def special(_req):
            return {"kind": "special"}

        @app.route("/files/{path:*}")
        def serve(req):
            return {"kind": "serve", "path": req.params["path"]}

        # Static /files beats wildcard matching empty
        self.assertEqual(app.handle("GET", "/files").json(), {"kind": "index"})
        self.assertEqual(app.handle("GET", "/files/").json(), {"kind": "index"})
        self.assertEqual(app.handle("GET", "/files/special").json(), {"kind": "special"})
        # Backtrack from static /files/special to wildcard on deeper path
        self.assertEqual(
            app.handle("GET", "/files/special/nested.txt").json(),
            {"kind": "serve", "path": "special/nested.txt"},
        )

        # Root wildcard with empty match
        app2 = MiniWeb()

        @app2.route("/{path:*}")
        def root_wc(req):
            return {"path": req.params["path"]}

        self.assertEqual(app2.handle("GET", "/").json(), {"path": ""})
        self.assertEqual(app2.handle("GET", "/a/b/c").json(), {"path": "a/b/c"})

    def test_percent_decoding_and_encoded_slash_in_single_segment(self):
        app = MiniWeb()

        @app.route("/users/me/settings")
        def me_settings(_req):
            return {"route": "me_settings"}

        @app.route("/users/{id}/profile")
        def user_profile(req):
            return {"id": req.params["id"]}

        @app.route("/users/{id}")
        def single_user(req):
            return {"single_id": req.params["id"]}

        r1 = app.handle("GET", "/users/alice%20smith/profile")
        self.assertEqual(r1.status_code, 200)
        self.assertEqual(r1.json(), {"id": "alice smith"})

        # %2F must NOT split segment before matching!
        r2 = app.handle("GET", "/users/a%2Fb/profile")
        self.assertEqual(r2.status_code, 200)
        self.assertEqual(r2.json(), {"id": "a/b"})

        # "me%2Fsettings" is ONE segment, so must match /users/{id}, NOT /users/me/settings!
        r3 = app.handle("GET", "/users/me%2Fsettings")
        self.assertEqual(r3.status_code, 200)
        self.assertEqual(r3.json(), {"single_id": "me/settings"})

        # UTF-8 and literal '+'
        r4 = app.handle("GET", "/users/%E4%B8%AD%E6%96%87+c++/profile")
        self.assertEqual(r4.status_code, 200)
        self.assertEqual(r4.json(), {"id": "中文+c++"})

    def test_head_fallback_and_explicit_head(self):
        app = MiniWeb()
        calls = []

        @app.route("/articles/{id}", methods=["GET"])
        def get_article(req):
            calls.append(("get", req.params["id"]))
            return JSONResponse(
                {"id": req.params["id"], "body": "long content"},
                status_code=201,
                headers={"X-Custom": "from-get", "ETag": '"v1"'},
            )

        @app.route("/explicit", methods=["GET"])
        def get_explicit(_req):
            calls.append(("explicit-get",))
            return Response("get-body", headers={"X-Source": "get"})

        @app.route("/explicit", methods=["HEAD"])
        def head_explicit(_req):
            calls.append(("explicit-head",))
            return Response(b"", status_code=200, headers={"X-Source": "head"})

        r_head = app.handle("HEAD", "/articles/7")
        self.assertEqual(r_head.status_code, 201)
        self.assertEqual(r_head.body, b"")
        self.assertEqual(r_head.headers.get("Content-Type"), "application/json")
        self.assertEqual(r_head.headers.get("X-Custom"), "from-get")
        self.assertEqual(r_head.headers.get("ETag"), '"v1"')
        self.assertEqual(calls[-1], ("get", "7"))

        r_exp = app.handle("HEAD", "/explicit")
        self.assertEqual(r_exp.status_code, 200)
        self.assertEqual(r_exp.body, b"")
        self.assertEqual(r_exp.headers.get("X-Source"), "head")
        self.assertEqual(calls[-1], ("explicit-head",))

    def test_405_method_not_allowed_and_allow_header(self):
        app = MiniWeb()

        @app.route("/only-get", methods=["GET"])
        def only_get(_req):
            return "ok"

        @app.route("/mixed", methods=["POST", "GET"])
        def mixed(_req):
            return "ok"

        @app.route("/write-only", methods=["PUT", "POST"])
        def write_only(_req):
            return "ok"

        @app.route("/branch/special", methods=["POST"])
        def branch_post(_req):
            return {"via": "static-post"}

        @app.route("/branch/{id}", methods=["GET"])
        def branch_get(req):
            return {"via": "param-get", "id": req.params["id"]}

        r1 = app.handle("POST", "/only-get")
        self.assertEqual(r1.status_code, 405)
        self.assertEqual(r1.headers.get("Allow"), "GET, HEAD")

        r2 = app.handle("DELETE", "/mixed")
        self.assertEqual(r2.status_code, 405)
        self.assertEqual(r2.headers.get("Allow"), "GET, HEAD, POST")

        r3 = app.handle("GET", "/write-only")
        self.assertEqual(r3.status_code, 405)
        self.assertEqual(r3.headers.get("Allow"), "POST, PUT")

        r4 = app.handle("HEAD", "/write-only")
        self.assertEqual(r4.status_code, 405)
        self.assertEqual(r4.headers.get("Allow"), "POST, PUT")

        # Method-aware backtracking across static/param branches
        self.assertEqual(
            app.handle("POST", "/branch/special").json(),
            {"via": "static-post"},
        )
        self.assertEqual(
            app.handle("GET", "/branch/special").json(),
            {"via": "param-get", "id": "special"},
        )
        r5 = app.handle("DELETE", "/branch/special")
        self.assertEqual(r5.status_code, 405)
        self.assertEqual(r5.headers.get("Allow"), "GET, HEAD, POST")


class TestIssue118MiddlewareAndHeaders(unittest.TestCase):
    def test_headers_multi_value_and_case_insensitivity(self):
        h = Headers([("Set-Cookie", "a=1"), ("X-Custom", "one")])
        h.add("set-cookie", "b=2")
        h.add("SET-COOKIE", "c=3")

        self.assertIn("set-cookie", h)
        self.assertIn("SET-COOKIE", h)
        self.assertIn("x-custom", h)
        self.assertEqual(h.get("Set-Cookie"), "a=1")
        self.assertEqual(h.get("missing", "fallback"), "fallback")
        self.assertEqual(h.get_list("set-cookie"), ["a=1", "b=2", "c=3"])
        self.assertEqual(h.get_list("missing"), [])
        self.assertEqual(
            h.items(),
            [
                ("Set-Cookie", "a=1"),
                ("X-Custom", "one"),
                ("set-cookie", "b=2"),
                ("SET-COOKIE", "c=3"),
            ],
        )

        # set() overwrites all previous values for that key
        h.set("Set-Cookie", "only=1")
        self.assertEqual(h.get("set-cookie"), "only=1")
        self.assertEqual(h.get_list("SET-COOKIE"), ["only=1"])
        self.assertEqual(len(h.items()), 2)

        # Copy preserves multi-values without sharing list
        h2 = Headers(h)
        h2.add("Set-Cookie", "second=2")
        self.assertEqual(h.get_list("Set-Cookie"), ["only=1"])
        self.assertEqual(h2.get_list("Set-Cookie"), ["only=1", "second=2"])

        # delete() removes all case-insensitive occurrences
        h2.delete("SET-COOKIE")
        self.assertNotIn("set-cookie", h2)
        self.assertEqual(h2.get_list("Set-Cookie"), [])
        self.assertEqual(h2.get("X-Custom"), "one")

    def test_multiple_set_cookies_on_response(self):
        app = MiniWeb()

        @app.route("/login")
        def login(_req):
            resp = JSONResponse({"logged_in": True})
            resp.set_cookie("session", "tok123", path="/", http_only=True, secure=True, same_site="Lax")
            resp.set_cookie("csrf", "xyz789", path="/api", same_site="Strict")
            resp.set_cookie("theme", "dark")
            return resp

        resp = app.handle("GET", "/login")
        cookies = resp.headers.get_list("Set-Cookie")
        self.assertEqual(len(cookies), 3)
        self.assertEqual(cookies[0], "session=tok123; Path=/; HttpOnly; Secure; SameSite=Lax")
        self.assertEqual(cookies[1], "csrf=xyz789; Path=/api; SameSite=Strict")
        self.assertEqual(cookies[2], "theme=dark; Path=/")

        cookie_items = [(k, v) for k, v in resp.headers.items() if k.lower() == "set-cookie"]
        self.assertEqual(len(cookie_items), 3)

    def test_outer_middleware_runs_exit_logic_on_handler_exceptions(self):
        class DomainError(Exception):
            pass

        class SpecificDomainError(DomainError):
            pass

        app = MiniWeb()
        trace: list[str] = []

        @app.use
        def mw1(req, call_next):
            trace.append("mw1-in")
            try:
                resp = call_next(req)
                trace.append("mw1-out")
                resp.headers.set("X-Request-Id", "req-42")
                resp.headers.add("Set-Cookie", "trace=mw1")
                return resp
            finally:
                trace.append("mw1-finally")

        @app.use
        def mw2(req, call_next):
            trace.append("mw2-in")
            resp = call_next(req)
            trace.append("mw2-out")
            resp.headers.set("X-Timing", "1ms")
            resp.headers.add("Set-Cookie", "trace=mw2")
            return resp

        @app.exception_handler(DomainError)
        def handle_domain(_req, exc):
            return JSONResponse({"error": "domain", "msg": str(exc)}, status_code=422)

        @app.exception_handler(SpecificDomainError)
        def handle_specific(_req, exc):
            return JSONResponse({"error": "specific", "msg": str(exc)}, status_code=409)

        @app.route("/http-err")
        def http_err(_req):
            raise HTTPException(403, "forbidden", headers={"X-Reason": "acl"})

        @app.route("/domain-err")
        def domain_err(_req):
            raise DomainError("base problem")

        @app.route("/specific-err")
        def specific_err(_req):
            raise SpecificDomainError("specific problem")

        @app.route("/unhandled")
        def unhandled(_req):
            raise RuntimeError("kaboom")

        # 1. HTTPException
        trace.clear()
        r1 = app.handle("GET", "/http-err")
        self.assertEqual(r1.status_code, 403)
        self.assertEqual(r1.json(), {"detail": "forbidden"})
        self.assertEqual(r1.headers.get("X-Reason"), "acl")
        self.assertEqual(r1.headers.get("X-Request-Id"), "req-42")
        self.assertEqual(r1.headers.get("X-Timing"), "1ms")
        self.assertEqual(r1.headers.get_list("Set-Cookie"), ["trace=mw2", "trace=mw1"])
        self.assertEqual(trace, ["mw1-in", "mw2-in", "mw2-out", "mw1-out", "mw1-finally"])

        # 2. Specific subclass matches more specific handler
        trace.clear()
        r2 = app.handle("GET", "/specific-err")
        self.assertEqual(r2.status_code, 409)
        self.assertEqual(r2.json(), {"error": "specific", "msg": "specific problem"})
        self.assertEqual(r2.headers.get("X-Request-Id"), "req-42")
        self.assertEqual(r2.headers.get("X-Timing"), "1ms")

        # 3. Base handler catches direct instance & unregistered subclass
        class ChildDomainError(DomainError):
            pass

        @app.route("/child-domain-err")
        def child_domain_err(_req):
            raise ChildDomainError("inherited")

        r3 = app.handle("GET", "/child-domain-err")
        self.assertEqual(r3.status_code, 422)
        self.assertEqual(r3.json(), {"error": "domain", "msg": "inherited"})
        self.assertEqual(r3.headers.get("X-Request-Id"), "req-42")

        # 4. Unregistered exception -> 500, outer middlewares still run
        r4 = app.handle("GET", "/unhandled")
        self.assertEqual(r4.status_code, 500)
        self.assertEqual(r4.headers.get("X-Request-Id"), "req-42")
        self.assertEqual(r4.headers.get("X-Timing"), "1ms")

    def test_outer_middleware_explicit_try_except_and_outermost_fallback(self):
        class MiddlewareAuthError(Exception):
            pass

        # Case A: Outer middleware explicitly catches inner middleware exception
        app = MiniWeb()

        @app.use
        def catcher(req, call_next):
            try:
                return call_next(req)
            except MiddlewareAuthError as exc:
                return JSONResponse({"caught_by": "outer_mw", "msg": str(exc)}, status_code=401)

        @app.use
        def auth_mw(req, call_next):
            if req.headers.get("Authorization") != "Bearer good":
                raise MiddlewareAuthError("bad token")
            return call_next(req)

        @app.route("/secret")
        def secret(_req):
            return {"secret": True}

        r_bad = app.handle("GET", "/secret")
        self.assertEqual(r_bad.status_code, 401)
        self.assertEqual(r_bad.json(), {"caught_by": "outer_mw", "msg": "bad token"})

        r_ok = app.handle("GET", "/secret", headers={"Authorization": "Bearer good"})
        self.assertEqual(r_ok.status_code, 200)
        self.assertEqual(r_ok.json(), {"secret": True})

        # Case B: Middleware raises HTTPException / registered exception with NO catching middleware
        app2 = MiniWeb()
        cleaned_up = []

        @app2.use
        def outer_finally(req, call_next):
            try:
                return call_next(req)
            finally:
                cleaned_up.append("done")

        @app2.use
        def failing_mw(req, call_next):
            if req.path == "/mw-http":
                raise HTTPException(401, "mw-unauthorized")
            if req.path == "/mw-custom":
                raise MiddlewareAuthError("mw-custom-err")
            return call_next(req)

        @app2.exception_handler(MiddlewareAuthError)
        def handle_mw_auth(_req, exc):
            return JSONResponse({"custom": str(exc)}, status_code=403)

        @app2.route("/ok")
        def ok(_req):
            return "ok"

        r1 = app2.handle("GET", "/mw-http")
        self.assertEqual(r1.status_code, 401)
        self.assertEqual(r1.json(), {"detail": "mw-unauthorized"})
        self.assertEqual(cleaned_up, ["done"])

        r2 = app2.handle("GET", "/mw-custom")
        self.assertEqual(r2.status_code, 403)
        self.assertEqual(r2.json(), {"custom": "mw-custom-err"})
        self.assertEqual(cleaned_up, ["done", "done"])

    def test_http_exception_not_swallowed_by_generic_exception_handler(self):
        app = MiniWeb()

        @app.exception_handler(Exception)
        def catch_all(_req, exc):
            return JSONResponse({"generic": str(exc)}, status_code=500)

        @app.route("/not-found")
        def not_found(_req):
            raise HTTPException(404, "item missing")

        @app.route("/crash")
        def crash(_req):
            raise ValueError("bad value")

        r1 = app.handle("GET", "/not-found")
        self.assertEqual(r1.status_code, 404)
        self.assertEqual(r1.json(), {"detail": "item missing"})

        r2 = app.handle("GET", "/crash")
        self.assertEqual(r2.status_code, 500)
        self.assertEqual(r2.json(), {"generic": "bad value"})

        # Explicit HTTPException handler overrides default
        @app.exception_handler(HTTPException)
        def custom_http(_req, exc):
            return JSONResponse({"custom_http": exc.detail}, status_code=exc.status_code)

        r3 = app.handle("GET", "/not-found")
        self.assertEqual(r3.status_code, 404)
        self.assertEqual(r3.json(), {"custom_http": "item missing"})


class TestIssue127NegotiationAndMount(unittest.TestCase):
    def test_negotiate_q_values_specificity_and_ties(self):
        # Empty / None
        self.assertIsNone(negotiate_content_type("application/json", []))
        self.assertEqual(negotiate_content_type(None, ["text/html", "application/json"]), "text/html")
        self.assertEqual(negotiate_content_type("", ["text/html", "application/json"]), "text/html")
        self.assertEqual(negotiate_content_type("   ", ["text/html", "application/json"]), "text/html")

        # q-value ordering
        self.assertEqual(
            negotiate_content_type(
                "text/html; q=0.5, application/json; q=0.9",
                ["text/html", "application/json"],
            ),
            "application/json",
        )

        # Case-insensitive and whitespace-tolerant; preserves original casing from supported
        self.assertEqual(
            negotiate_content_type(
                "  Application/JSON ; Q = 0.8 , Text/HTML ; q = 0.7  ",
                ["Text/HTML", "Application/Json"],
            ),
            "Application/Json",
        )

        # Explicit q=0 rejection overrides */* and type/*
        self.assertEqual(
            negotiate_content_type(
                "text/html;q=0, */*;q=0.8",
                ["text/html", "application/json"],
            ),
            "application/json",
        )
        self.assertIsNone(
            negotiate_content_type("text/html;q=0, */*;q=0.8", ["text/html"])
        )
        self.assertIsNone(
            negotiate_content_type("text/html;q=0.000, */*;q=0", ["text/html", "application/json"])
        )
        self.assertEqual(
            negotiate_content_type(
                "*/*;q=0.8, text/html;q=0",
                ["text/html", "application/json"],
            ),
            "application/json",
        )
        self.assertEqual(
            negotiate_content_type(
                "text/plain;q=0, text/*;q=0.9",
                ["text/plain", "text/html"],
            ),
            "text/html",
        )
        # More specific positive overrides less specific q=0
        self.assertEqual(
            negotiate_content_type(
                "text/html;q=0.9, text/*;q=0",
                ["text/plain", "text/html"],
            ),
            "text/html",
        )

        # Tie on q -> higher specificity wins (type/subtype > type/* > */*)
        self.assertEqual(
            negotiate_content_type(
                "*/*;q=0.8, text/*;q=0.8, text/plain;q=0.8",
                ["application/json", "text/html", "text/plain"],
            ),
            "text/plain",
        )
        self.assertEqual(
            negotiate_content_type(
                "*/*;q=0.8, text/*;q=0.8",
                ["application/json", "text/html"],
            ),
            "text/html",
        )

        # Higher q beats higher specificity
        self.assertEqual(
            negotiate_content_type(
                "text/html;q=0.5, */*;q=0.9",
                ["text/html", "application/json"],
            ),
            "application/json",
        )

        # Tie on q AND specificity -> supported list order wins
        self.assertEqual(
            negotiate_content_type(
                "application/json;q=0.8, text/html;q=0.8",
                ["text/html", "application/json"],
            ),
            "text/html",
        )

        # Malformed q and invalid media ranges safely ignored -> None (406)
        self.assertIsNone(negotiate_content_type("text/html; q=1.5", ["text/html"]))
        self.assertIsNone(negotiate_content_type("text/html; q=-0.1", ["text/html"]))
        self.assertIsNone(negotiate_content_type("text/html; q=abc", ["text/html"]))
        self.assertIsNone(negotiate_content_type("text/html; q=nan", ["text/html"]))
        self.assertIsNone(negotiate_content_type("*/json", ["application/json"]))
        self.assertIsNone(negotiate_content_type("text/xml", ["application/json"]))
        self.assertEqual(
            negotiate_content_type(
                "text/html; q=invalid, application/json; q=0.5",
                ["text/html", "application/json"],
            ),
            "application/json",
        )

        # Media parameters
        self.assertEqual(
            negotiate_content_type(
                "text/html; level=1; q=0.9, text/html; q=0.5",
                ["text/html; level=1", "text/html"],
            ),
            "text/html; level=1",
        )
        self.assertEqual(
            negotiate_content_type(
                "text/html; charset=utf-8; q=0.9, application/json; q=0.5",
                ["text/html", "application/json"],
            ),
            "text/html",
        )

    def test_nested_mount_prefix_boundaries_root_path_and_middleware_isolation(self):
        trace: list[str] = []

        root = MiniWeb()
        api = MiniWeb()
        v1 = MiniWeb()
        admin = MiniWeb()

        @root.use
        def root_mw(req, call_next):
            trace.append("root-in")
            req.state["from_root"] = True
            resp = call_next(req)
            resp.headers.set("X-Root", "1")
            trace.append("root-out")
            return resp

        @api.use
        def api_mw(req, call_next):
            trace.append("api-in")
            resp = call_next(req)
            resp.headers.set("X-Api", "1")
            trace.append("api-out")
            return resp

        @admin.use
        def admin_mw(req, call_next):
            trace.append("admin-in")
            resp = call_next(req)
            resp.headers.set("X-Admin", "1")
            trace.append("admin-out")
            return resp

        @root.route("/home")
        def home(req):
            return {"path": req.path, "root_path": req.root_path}

        @root.route("/apiv2/status")
        def apiv2_status(req):
            return {"route": "apiv2", "path": req.path, "root_path": req.root_path}

        @v1.route("/")
        def v1_index(req):
            return {
                "path": req.path,
                "root_path": req.root_path,
                "from_root": req.state.get("from_root"),
            }

        @v1.route("/items/{id:\\d+}")
        def v1_item(req):
            return {
                "id": req.params["id"],
                "path": req.path,
                "root_path": req.root_path,
                "from_root": req.state.get("from_root"),
            }

        @admin.route("/panel")
        def admin_panel(req):
            return {"path": req.path, "root_path": req.root_path}

        # Mount BEFORE adding v1 middleware to also verify dynamic isolation
        api.mount("/v1/", v1)
        root.mount("/api/", api)
        root.mount("/admin", admin)

        @v1.use
        def v1_mw(req, call_next):
            trace.append("v1-in")
            resp = call_next(req)
            resp.headers.set("X-V1", "1")
            trace.append("v1-out")
            return resp

        # 1. Nested mount subpath
        trace.clear()
        r1 = root.handle("GET", "/api/v1/items/42")
        self.assertEqual(r1.status_code, 200)
        self.assertEqual(
            r1.json(),
            {"id": "42", "path": "/items/42", "root_path": "/api/v1", "from_root": True},
        )
        self.assertEqual(r1.headers.get("X-Root"), "1")
        self.assertEqual(r1.headers.get("X-Api"), "1")
        self.assertEqual(r1.headers.get("X-V1"), "1")
        self.assertIsNone(r1.headers.get("X-Admin"))
        self.assertEqual(trace, ["root-in", "api-in", "v1-in", "v1-out", "api-out", "root-out"])

        # 2. Exact prefix match -> sub_path == "/" and clean root_path
        trace.clear()
        r2 = root.handle("GET", "/api/v1")
        self.assertEqual(r2.status_code, 200)
        self.assertEqual(
            r2.json(),
            {"path": "/", "root_path": "/api/v1", "from_root": True},
        )
        r2_slash = root.handle("GET", "/api/v1/")
        self.assertEqual(r2_slash.status_code, 200)
        self.assertEqual(r2_slash.json()["path"], "/")
        self.assertEqual(r2_slash.json()["root_path"], "/api/v1")

        # 3. Segment boundary: /apiv2/status MUST NOT match /api mount!
        trace.clear()
        r3 = root.handle("GET", "/apiv2/status")
        self.assertEqual(r3.status_code, 200)
        self.assertEqual(r3.json(), {"route": "apiv2", "path": "/apiv2/status", "root_path": ""})
        self.assertEqual(trace, ["root-in", "root-out"])
        self.assertIsNone(r3.headers.get("X-Api"))
        self.assertIsNone(r3.headers.get("X-V1"))

        # 4. Parent normal route MUST NOT run sub-app middlewares
        trace.clear()
        r4 = root.handle("GET", "/home")
        self.assertEqual(r4.status_code, 200)
        self.assertEqual(trace, ["root-in", "root-out"])
        self.assertIsNone(r4.headers.get("X-Api"))
        self.assertIsNone(r4.headers.get("X-Admin"))

        # 5. Sibling mount MUST NOT run api/v1 middlewares
        trace.clear()
        r5 = root.handle("GET", "/admin/panel")
        self.assertEqual(r5.status_code, 200)
        self.assertEqual(r5.json(), {"path": "/panel", "root_path": "/admin"})
        self.assertEqual(trace, ["root-in", "admin-in", "admin-out", "root-out"])
        self.assertIsNone(r5.headers.get("X-Api"))
        self.assertIsNone(r5.headers.get("X-V1"))

        # 6. HEAD and 405 inside nested mount
        r_head = root.handle("HEAD", "/api/v1/items/42")
        self.assertEqual(r_head.status_code, 200)
        self.assertEqual(r_head.body, b"")
        self.assertEqual(r_head.headers.get("X-V1"), "1")

        r_405 = root.handle("POST", "/api/v1/items/42")
        self.assertEqual(r_405.status_code, 405)
        self.assertEqual(r_405.headers.get("Allow"), "GET, HEAD")
        self.assertEqual(r_405.headers.get("X-Root"), "1")

    def test_longest_mount_prefix_precedence(self):
        root = MiniWeb()
        api_v1 = MiniWeb()
        api_v2 = MiniWeb()

        @api_v1.route("/{rest:*}")
        def h1(req):
            return {"app": "v1", "root_path": req.root_path, "rest": req.params["rest"]}

        @api_v2.route("/ping")
        def h2(req):
            return {"app": "v2", "root_path": req.root_path}

        root.mount("/api", api_v1)
        root.mount("/api/v2", api_v2)

        r = root.handle("GET", "/api/v2/ping")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json(), {"app": "v2", "root_path": "/api/v2"})

    def test_negotiation_406_and_mounted_subapp_exceptions_and_cookies(self):
        class SubDomainError(Exception):
            pass

        root = MiniWeb()
        api = MiniWeb()

        @root.use
        def root_mw(req, call_next):
            resp = call_next(req)
            resp.headers.add("Set-Cookie", "root=1")
            resp.headers.set("X-Root-Trace", "ok")
            return resp

        @root.exception_handler(SubDomainError)
        def parent_err_handler(_req, exc):
            return JSONResponse({"handled_by": "parent", "msg": str(exc)}, status_code=422)

        @api.use
        def api_mw(req, call_next):
            resp = call_next(req)
            resp.headers.add("Set-Cookie", "api=1")
            return resp

        @api.route("/data")
        def data(req):
            chosen = negotiate_content_type(
                req.headers.get("Accept"),
                ["application/json", "text/plain"],
            )
            if chosen is None:
                raise HTTPException(406, "Not Acceptable")
            if chosen == "application/json":
                resp = JSONResponse({"ok": True})
            else:
                resp = TextResponse("ok")
            resp.set_cookie("sub", "1")
            return resp

        @api.route("/sub-err")
        def sub_err(_req):
            raise SubDomainError("from sub")

        root.mount("/api", api)

        r_406 = root.handle("GET", "/api/data", headers={"Accept": "application/xml"})
        self.assertEqual(r_406.status_code, 406)
        self.assertEqual(r_406.headers.get("X-Root-Trace"), "ok")
        self.assertEqual(r_406.headers.get_list("Set-Cookie"), ["api=1", "root=1"])

        r_txt = root.handle(
            "GET",
            "/api/data",
            headers={"Accept": "application/json;q=0, text/*;q=0.9"},
        )
        self.assertEqual(r_txt.status_code, 200)
        self.assertEqual(r_txt.text, "ok")
        self.assertEqual(
            r_txt.headers.get_list("Set-Cookie"),
            ["sub=1; Path=/", "api=1", "root=1"],
        )

        # Parent exception handler catches sub-app exception and both middlewares still run exit logic
        r_err = root.handle("GET", "/api/sub-err")
        self.assertEqual(r_err.status_code, 422)
        self.assertEqual(r_err.json(), {"handled_by": "parent", "msg": "from sub"})
        self.assertEqual(r_err.headers.get("X-Root-Trace"), "ok")
        self.assertEqual(r_err.headers.get_list("Set-Cookie"), ["api=1", "root=1"])


class TestIssue139SecurityAndIsolation(unittest.TestCase):
    def test_safe_join_valid_and_traversal_attacks(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp) / "static"
            base.mkdir()
            (base / "docs").mkdir()
            (base / "docs" / "hello.txt").write_text("hi", encoding="utf-8")
            (base / "docs" / "foo..bar.txt").write_text("dots", encoding="utf-8")
            (base / "docs" / "my file.txt").write_text("space", encoding="utf-8")

            # Valid paths
            self.assertEqual(
                safe_join(base, "docs/hello.txt"),
                (base / "docs" / "hello.txt").resolve(),
            )
            self.assertEqual(
                safe_join(base, "/docs/hello.txt"),
                (base / "docs" / "hello.txt").resolve(),
            )
            self.assertEqual(
                safe_join(base, "./docs/hello.txt"),
                (base / "docs" / "hello.txt").resolve(),
            )
            self.assertEqual(
                safe_join(base, "docs/foo..bar.txt"),
                (base / "docs" / "foo..bar.txt").resolve(),
            )
            self.assertEqual(
                safe_join(base, "docs/my%20file.txt"),
                (base / "docs" / "my file.txt").resolve(),
            )

            # All traversal / smuggling attacks must raise HTTPException(400 or 403)
            bad_paths = [
                "",
                "/",
                "///",
                ".",
                "./",
                "..",
                "../secret.txt",
                "../../etc/passwd",
                "docs/../../secret.txt",
                "docs/../hello.txt",
                "%2e%2e",
                "%2e%2e/secret.txt",
                "%2E%2E%2Fsecret.txt",
                "..%2fsecret.txt",
                ".%2e/secret.txt",
                "%2e./secret.txt",
                "%252e%252e/secret.txt",
                "%252e%252e%252fsecret.txt",
                "%25252e%25252e%25252fsecret.txt",
                "..\\secret.txt",
                "docs\\..\\..\\secret.txt",
                "\\etc\\passwd",
                "\\\\server\\share\\file",
                "..%5csecret.txt",
                "%2e%2e%5Csecret.txt",
                "%252e%252e%255csecret.txt",
                "docs/hello.txt\x00.png",
                "docs/hello.txt%00.png",
                "docs/hello.txt%2500.png",
                "C:/Windows/System32/cmd.exe",
                "c:secret.txt",
                "/C:/Windows/win.ini",
            ]
            for bad in bad_paths:
                with self.subTest(bad=bad):
                    with self.assertRaises(HTTPException) as ctx:
                        safe_join(base, bad)
                    self.assertIn(ctx.exception.status_code, (400, 403))

    def test_safe_join_symlink_escape(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            base = root / "static"
            sibling = root / "static_secret"
            base.mkdir()
            sibling.mkdir()
            secret_file = sibling / "flag.txt"
            secret_file.write_text("TOP_SECRET", encoding="utf-8")
            internal_file = base / "real.txt"
            internal_file.write_text("PUBLIC", encoding="utf-8")

            escape_link = base / "escape.txt"
            escape_dir_link = base / "escape_dir"
            internal_link = base / "ok_link.txt"

            try:
                os.symlink(secret_file, escape_link)
                os.symlink(sibling, escape_dir_link, target_is_directory=True)
                os.symlink(internal_file, internal_link)
            except (OSError, NotImplementedError):
                # Unprivileged Windows cannot create symlinks; verify the exact same
                # symlink-target resolution logic via mocked Path.resolve.
                real_resolve = Path.resolve
                base_r = base.resolve()
                secret_r = secret_file.resolve()
                internal_r = internal_file.resolve()

                def fake_resolve(self_path: Path, strict: bool = False) -> Path:
                    if self_path == base_r / "escape.txt":
                        return secret_r
                    if self_path == base_r / "escape_dir" / "flag.txt":
                        return secret_r
                    if self_path == base_r / "ok_link.txt":
                        return internal_r
                    return real_resolve(self_path, strict=strict)

                with mock.patch.object(Path, "resolve", fake_resolve):
                    self.assertEqual(safe_join(base, "ok_link.txt"), internal_r)
                    with self.assertRaises(HTTPException) as ctx1:
                        safe_join(base, "escape.txt")
                    self.assertIn(ctx1.exception.status_code, (400, 403))
                    with self.assertRaises(HTTPException) as ctx2:
                        safe_join(base, "escape_dir/flag.txt")
                    self.assertIn(ctx2.exception.status_code, (400, 403))
                return

            # Internal symlink stays inside base -> allowed
            self.assertEqual(safe_join(base, "ok_link.txt"), internal_file.resolve())

            # External file symlink and dir symlink (including prefix-collision sibling!) -> rejected
            with self.assertRaises(HTTPException) as ctx1:
                safe_join(base, "escape.txt")
            self.assertIn(ctx1.exception.status_code, (400, 403))

            with self.assertRaises(HTTPException) as ctx2:
                safe_join(base, "escape_dir/flag.txt")
            self.assertIn(ctx2.exception.status_code, (400, 403))

    def test_safe_join_containment_prefix_collision_cross_platform(self):
        """Verify containment rejects symlink-resolved escapes (including sibling prefix collision)
        on all platforms, even when OS permissions prevent creating real symlinks."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            base = root / "static"
            sibling = root / "static_secret"
            base.mkdir()
            sibling.mkdir()
            secret = sibling / "flag.txt"
            secret.write_text("SECRET", encoding="utf-8")

            real_resolve = Path.resolve

            def fake_resolve(self_path: Path, strict: bool = False) -> Path:
                if self_path.name == "sneaky_link":
                    return secret
                return real_resolve(self_path, strict=strict)

            with mock.patch.object(Path, "resolve", fake_resolve):
                with self.assertRaises(HTTPException) as ctx:
                    safe_join(base, "sneaky_link")
                self.assertIn(ctx.exception.status_code, (400, 403))

    def test_http_wildcard_and_mount_traversal_rejected(self):
        app = MiniWeb()
        pub = MiniWeb()

        @pub.route("/files/{path:*}")
        def pub_files(req):
            return {"path": req.params["path"]}

        @app.route("/admin/secret")
        def admin_secret(_req):
            return {"secret": "classified"}

        @app.route("/static/{path:*}")
        def static_files(req):
            return {"path": req.params["path"]}

        app.mount("/public", pub)

        # Valid filenames containing dots inside segments work
        r_ok = app.handle("GET", "/static/v1.0/foo..bar.txt")
        self.assertEqual(r_ok.status_code, 200)
        self.assertEqual(r_ok.json(), {"path": "v1.0/foo..bar.txt"})

        attack_urls = [
            "/static/../admin/secret",
            "/static/../../etc/passwd",
            "/static/%2e%2e/admin/secret",
            "/static/%2E%2E%2Fadmin/secret",
            "/static/%252e%252e%252fadmin/secret",
            "/static/..\\admin\\secret",
            "/static/..%5cadmin/secret",
            "/static/file%00.txt",
            "/public/../admin/secret",
            "/public/%2e%2e/admin/secret",
            "/public/%252e%252e/admin/secret",
        ]
        for url in attack_urls:
            with self.subTest(url=url):
                resp = app.handle("GET", url)
                self.assertIn(resp.status_code, (400, 403))

    def test_request_state_and_params_sequential_isolation(self):
        r1 = Request("GET", "/a")
        r2 = Request("GET", "/b")
        r1.state["user"] = "alice"
        r1.params["id"] = "1"
        self.assertIsNot(r1.state, r2.state)
        self.assertIsNot(r1.params, r2.params)
        self.assertEqual(r2.state, {})
        self.assertEqual(r2.params, {})

        app = MiniWeb()

        @app.route("/set/{name}")
        def set_state(req):
            prev_user = req.state.get("user")
            req.state["user"] = req.params["name"]
            return {"prev_user": prev_user, "current": req.state["user"]}

        @app.route("/check")
        def check_state(req):
            return {"state": dict(req.state), "params": dict(req.params)}

        resp1 = app.handle("GET", "/set/alice")
        self.assertEqual(resp1.json(), {"prev_user": None, "current": "alice"})

        resp2 = app.handle("GET", "/set/bob")
        self.assertEqual(resp2.json(), {"prev_user": None, "current": "bob"})

        resp3 = app.handle("GET", "/check")
        self.assertEqual(resp3.json(), {"state": {}, "params": {}})

    def test_concurrent_request_state_isolation_stress(self):
        app = MiniWeb()
        sub = MiniWeb()

        @app.use
        def auth_mw(req, call_next):
            # Must always start completely empty for every new request
            if req.state:
                return JSONResponse({"leaked_before": dict(req.state)}, status_code=500)
            req.state["user"] = req.headers.get("X-User")
            req.state["nonce"] = req.headers.get("X-Nonce")
            resp = call_next(req)
            if req.state.get("user") != req.headers.get("X-User"):
                return JSONResponse({"leaked_after": dict(req.state)}, status_code=500)
            return resp

        @sub.route("/whoami/{id}")
        def whoami(req):
            # Yield thread to maximize interleaving across workers
            time.sleep(0.002)
            req.state["seen_id"] = req.params["id"]
            return {
                "user": req.state.get("user"),
                "nonce": req.state.get("nonce"),
                "id": req.params.get("id"),
                "seen_id": req.state.get("seen_id"),
                "state_keys": sorted(req.state.keys()),
            }

        app.mount("/api", sub)

        num_workers = 16
        requests_per_worker = 15
        barrier = threading.Barrier(num_workers)
        errors: list[str] = []

        def worker(worker_id: int) -> None:
            barrier.wait()
            for i in range(requests_per_worker):
                user = f"user-{worker_id}"
                nonce = f"nonce-{worker_id}-{i}"
                rid = f"{worker_id}_{i}"
                resp = app.handle(
                    "GET",
                    f"/api/whoami/{rid}",
                    headers={"X-User": user, "X-Nonce": nonce},
                )
                if resp.status_code != 200:
                    errors.append(f"bad status {resp.status_code}: {resp.text}")
                    continue
                data = resp.json()
                expected = {
                    "user": user,
                    "nonce": nonce,
                    "id": rid,
                    "seen_id": rid,
                    "state_keys": ["nonce", "seen_id", "user"],
                }
                if data != expected:
                    errors.append(f"state leak: expected={expected}, got={data}")

        with ThreadPoolExecutor(max_workers=num_workers) as pool:
            futures = [pool.submit(worker, wid) for wid in range(num_workers)]
            for f in futures:
                f.result()

        self.assertEqual(errors, [])


if __name__ == "__main__":
    unittest.main()
