from __future__ import annotations

from dataclasses import dataclass

from mvccdb.errors import SyntaxErrorDB


@dataclass(frozen=True, slots=True)
class Token:
    kind: str   # 'IDENT', 'QIDENT', 'INT', 'FLOAT', 'STRING', 'OP', 'SYMBOL', 'EOF'
    value: str
    pos: int


_TWO_CHAR_OPS = {"!=", "<>", "<=", ">="}
_SINGLE_CHAR_SYMBOLS = {"(", ")", ",", ";", "."}
_SINGLE_CHAR_OPS = {"+", "-", "*", "/", "%", "=", "<", ">"}


def tokenize(sql: str) -> list[Token]:
    tokens: list[Token] = []
    n = len(sql)
    i = 0

    while i < n:
        ch = sql[i]

        # Whitespace
        if ch.isspace():
            i += 1
            continue

        # Line comment -- ...
        if ch == "-" and i + 1 < n and sql[i + 1] == "-":
            i += 2
            while i < n and sql[i] != "\n":
                i += 1
            continue

        # Block comment /* ... */
        if ch == "/" and i + 1 < n and sql[i + 1] == "*":
            start = i
            i += 2
            end = sql.find("*/", i)
            if end == -1:
                raise SyntaxErrorDB(f"Unterminated block comment at position {start}")
            i = end + 2
            continue

        # Single-quoted string literal ('' escapes single quote)
        if ch == "'":
            start = i
            i += 1
            buf: list[str] = []
            closed = False
            while i < n:
                c = sql[i]
                if c == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        buf.append("'")
                        i += 2
                        continue
                    i += 1
                    closed = True
                    break
                buf.append(c)
                i += 1
            if not closed:
                raise SyntaxErrorDB(f"Unterminated string literal at position {start}")
            tokens.append(Token("STRING", "".join(buf), start))
            continue

        # Double-quoted identifier ("" escapes double quote)
        if ch == '"':
            start = i
            i += 1
            buf = []
            closed = False
            while i < n:
                c = sql[i]
                if c == '"':
                    if i + 1 < n and sql[i + 1] == '"':
                        buf.append('"')
                        i += 2
                        continue
                    i += 1
                    closed = True
                    break
                buf.append(c)
                i += 1
            if not closed:
                raise SyntaxErrorDB(f"Unterminated quoted identifier at position {start}")
            if not buf:
                raise SyntaxErrorDB(f"Empty quoted identifier at position {start}")
            tokens.append(Token("QIDENT", "".join(buf).lower(), start))
            continue

        # Number literal (int or float, including leading dot like .5)
        if ch.isdigit() or (ch == "." and i + 1 < n and sql[i + 1].isdigit()):
            start = i
            is_float = False
            while i < n and sql[i].isdigit():
                i += 1
            if i < n and sql[i] == ".":
                is_float = True
                i += 1
                while i < n and sql[i].isdigit():
                    i += 1
            if i < n and sql[i] in ("e", "E"):
                is_float = True
                i += 1
                if i < n and sql[i] in ("+", "-"):
                    i += 1
                exp_start = i
                while i < n and sql[i].isdigit():
                    i += 1
                if i == exp_start:
                    raise SyntaxErrorDB(f"Invalid numeric exponent at position {start}")
            # Reject trailing identifier chars attached directly to a number like 123abc
            if i < n and (sql[i].isalpha() or sql[i] == "_"):
                raise SyntaxErrorDB(f"Invalid numeric literal at position {start}")
            raw = sql[start:i]
            tokens.append(Token("FLOAT" if is_float else "INT", raw, start))
            continue

        # Two-char operators
        if i + 1 < n and sql[i:i + 2] in _TWO_CHAR_OPS:
            op = sql[i:i + 2]
            tokens.append(Token("OP", "!=" if op == "<>" else op, i))
            i += 2
            continue

        # Single-char symbols / operators
        if ch in _SINGLE_CHAR_SYMBOLS:
            tokens.append(Token("SYMBOL", ch, i))
            i += 1
            continue

        if ch in _SINGLE_CHAR_OPS:
            tokens.append(Token("OP", ch, i))
            i += 1
            continue

        # Identifier or keyword
        if ch.isalpha() or ch == "_":
            start = i
            i += 1
            while i < n and (sql[i].isalnum() or sql[i] == "_"):
                i += 1
            word = sql[start:i].lower()
            tokens.append(Token("IDENT", word, start))
            continue

        raise SyntaxErrorDB(f"Unexpected character {ch!r} at position {i}")

    tokens.append(Token("EOF", "", n))
    return tokens
