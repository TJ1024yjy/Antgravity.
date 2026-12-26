from __future__ import annotations

import re
from mvccdb.errors import SyntaxErrorDB


KEYWORDS = frozenset({
    "SELECT", "FROM", "WHERE", "CREATE", "TABLE", "INDEX", "DROP", "IF", "EXISTS",
    "ON", "INSERT", "INTO", "VALUES", "UPDATE", "SET", "DELETE",
    "JOIN", "INNER", "LEFT", "RIGHT", "OUTER", "CROSS", "AS",
    "AND", "OR", "NOT", "NULL", "IS", "IN", "BETWEEN", "LIKE", "ILIKE",
    "GROUP", "BY", "HAVING", "ORDER", "ASC", "DESC", "NULLS", "FIRST", "LAST",
    "LIMIT", "OFFSET", "DISTINCT", "ALL", "FOR",
    "PRIMARY", "KEY", "UNIQUE", "DEFAULT",
    "BEGIN", "START", "TRANSACTION", "WORK", "ISOLATION", "LEVEL",
    "SERIALIZABLE", "SNAPSHOT", "REPEATABLE", "READ", "COMMITTED",
    "COMMIT", "END", "ROLLBACK", "SAVEPOINT", "TO", "RELEASE",
    "TRUE", "FALSE", "UNKNOWN",
    "CASE", "WHEN", "THEN", "ELSE",
})

_TOKEN_SPEC = [
    ("WS",       r"[ \t\r\n]+"),
    ("COMMENT1", r"--[^\n]*"),
    ("COMMENT2", r"/\*[\s\S]*?\*/"),
    ("FLOAT",    r"(?:\d+\.\d*|\.\d+)(?:[eE][+-]?\d+)?|\d+[eE][+-]?\d+"),
    ("INT",      r"\d+"),
    ("STRING",   r"'(?:''|[^'])*'"),
    ("QIDENT",   r'"(?:""|[^"])*"|`[^`]*`'),
    ("OP2",      r"<>|!=|<=|>=|\|\|"),
    ("OP1",      r"[=<>+\-*/%(),;.]"),
    ("IDENT",    r"[A-Za-z_][A-Za-z0-9_]*"),
    ("MISMATCH", r"."),
]

_MASTER_RE = re.compile("|".join(f"(?P<{name}>{pat})" for name, pat in _TOKEN_SPEC))


class Token:
    __slots__ = ("kind", "value", "upper", "pos")

    def __init__(self, kind: str, value: str, upper: str, pos: int):
        self.kind = kind      # 'KW', 'IDENT', 'QIDENT', 'INT', 'FLOAT', 'STRING', 'OP', 'EOF'
        self.value = value    # unescaped or raw string
        self.upper = upper    # uppercase for KW/IDENT/OP, empty otherwise
        self.pos = pos

    def __repr__(self) -> str:
        return f"Token({self.kind}, {self.value!r})"


def tokenize(sql: str) -> list[Token]:
    tokens: list[Token] = []
    pos = 0
    n = len(sql)
    for m in _MASTER_RE.finditer(sql):
        if m.start() != pos:
            raise SyntaxErrorDB(f"Unexpected character at position {pos} in SQL")
        pos = m.end()
        kind = m.lastgroup
        raw = m.group()

        if kind == "WS" or kind == "COMMENT1" or kind == "COMMENT2":
            continue
        elif kind == "IDENT":
            up = raw.upper()
            if up in KEYWORDS:
                tokens.append(Token("KW", raw, up, m.start()))
            else:
                tokens.append(Token("IDENT", raw.lower(), up, m.start()))
        elif kind == "INT":
            tokens.append(Token("INT", raw, "", m.start()))
        elif kind == "FLOAT":
            tokens.append(Token("FLOAT", raw, "", m.start()))
        elif kind == "STRING":
            inner = raw[1:-1]
            if "''" in inner:
                inner = inner.replace("''", "'")
            tokens.append(Token("STRING", inner, "", m.start()))
        elif kind == "QIDENT":
            if raw[0] == '"':
                inner = raw[1:-1].replace('""', '"')
            else:
                inner = raw[1:-1]
            if not inner:
                raise SyntaxErrorDB(f"Empty quoted identifier at position {m.start()}")
            tokens.append(Token("QIDENT", inner, inner.upper(), m.start()))
        elif kind == "OP2" or kind == "OP1":
            op = "!=" if raw == "<>" else raw
            tokens.append(Token("OP", op, op, m.start()))
        else:
            # Check for unclosed string or block comment
            if raw in ("'", '"', "`"):
                raise SyntaxErrorDB(f"Unclosed quote at position {m.start()}")
            raise SyntaxErrorDB(f"Invalid character {raw!r} at position {m.start()}")

    if pos != n:
        raise SyntaxErrorDB(f"Unexpected input at position {pos}")

    tokens.append(Token("EOF", "", "EOF", n))
    return tokens
