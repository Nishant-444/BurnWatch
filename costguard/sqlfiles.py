"""Split a .sql file into individual statements; fill ${NAME} placeholders."""
import re

_PLACEHOLDER = re.compile(r"\$\{([A-Z0-9_]+)\}")


def render_sql(text: str, values: dict[str, str]) -> str:
    """Replace ${NAME} with values[NAME], escaped for a single-quoted SQL literal.

    Keeps secrets (e.g. the Lightning API key) out of the committed .sql files.
    An unknown NAME raises KeyError so a typo never submits a literal placeholder.
    """
    def sub(m: re.Match) -> str:
        name = m.group(1)
        if name not in values:
            raise KeyError(f"no value for SQL placeholder ${{{name}}}")
        return str(values[name]).replace("'", "''")

    return _PLACEHOLDER.sub(sub, text)


def split_sql(text: str) -> list[str]:
    statements: list[str] = []
    buf: list[str] = []
    in_str = False
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        if in_str:
            buf.append(ch)
            if ch == "'":
                if i + 1 < n and text[i + 1] == "'":  # escaped quote ''
                    buf.append("'")
                    i += 1
                else:
                    in_str = False
        elif ch == "'":
            in_str = True
            buf.append(ch)
        elif ch == "-" and text.startswith("--", i):
            nl = text.find("\n", i)
            i = n if nl == -1 else nl  # skip comment; keep the newline
            continue
        elif ch == ";":
            statements.append("".join(buf))
            buf = []
        else:
            buf.append(ch)
        i += 1
    statements.append("".join(buf))
    return [s.strip() for s in statements if s.strip()]
