"""One-off: translate epias_dbt models from BigQuery SQL to DuckDB SQL.

Masks the Jinja (ref/source/this/target/cutoff), drops is_incremental blocks
and BigQuery-only config (every model becomes a plain table/view: the full
build takes seconds on DuckDB, incremental only existed to save BigQuery bytes),
translates with sqlglot, then restores the Jinja.

usage: python scripts/port_dbt_to_duckdb.py [--write] [model.sql ...]
"""
import re
import sys
from pathlib import Path

import sqlglot

ROOT = Path(__file__).resolve().parents[1] / "epias_dbt"

JINJA = re.compile(r"\{\{.*?\}\}", re.S)
INCR = re.compile(r"\{%-?\s*if is_incremental\(\)\s*-?%\}.*?\{%-?\s*endif\s*-?%\}", re.S)
SET = re.compile(r"\{%-?\s*set\b.*?%\}", re.S)
CONFIG = re.compile(r"\{\{\s*config\((.*?)\)\s*\}\}", re.S)


def tidy_comments(sql: str) -> str:
    """sqlglot emits /* */ comments glued onto code lines; put each back on its own `--` line above."""
    out = []
    for line in sql.splitlines():
        comments = re.findall(r"/\*(.*?)\*/", line)
        if not comments:
            out.append(line)
            continue
        indent = re.match(r"\s*", line).group(0)
        out += [(indent + "-- " + c.strip()).rstrip() for c in comments]
        code = re.sub(r"\s*/\*.*?\*/", "", line).rstrip()
        if code.strip():
            out.append(code)
    return "\n".join(out)


def port(text: str, default_mat: str) -> str:
    m = CONFIG.search(text)
    mat = default_mat
    if m:
        mm = re.search(r"materialized\s*=\s*['\"](\w+)['\"]", m.group(1))
        if mm:
            mat = "table" if mm.group(1) == "incremental" else mm.group(1)
    body = CONFIG.sub("", text, count=1)
    body = INCR.sub("", body)
    body = SET.sub("", body)

    masks = {}

    def mask(match):
        key = f"__j{len(masks)}__"
        masks[key] = match.group(0)
        return key

    # tables written by the Python ML jobs become a dbt source
    body = re.sub(r"`?\{\{\s*target\.database\s*\}\}\.\{\{\s*target\.schema\s*\}\}\.(\w+)`?",
                  r"{{ source('gold', '\1') }}", body)
    body = JINJA.sub(mask, body)

    out = sqlglot.transpile(body, read="bigquery", write="duckdb", pretty=True, comments=True)
    sql = tidy_comments(";\n".join(out))
    for key, val in masks.items():
        sql = sql.replace(key, val)
    if not m:
        header = ""
    elif default_mat == "test":  # singular tests keep their own config (severity etc.)
        header = m.group(0) + "\n\n"
    else:
        header = f"{{{{ config(materialized='{mat}') }}}}\n\n"
    return header + sql + "\n"


def main(argv):
    write = "--write" in argv
    files = [Path(a) for a in argv[1:] if a.endswith(".sql")] or \
        sorted((ROOT / "models").rglob("*.sql")) + sorted((ROOT / "tests").glob("*.sql"))
    for f in files:
        default = "test" if "tests" in f.parts else "view" if "staging" in f.parts else "table"
        try:
            new = port(f.read_text(encoding="utf-8"), default)
        except Exception as e:
            print(f"FAIL {f.name}: {e}".splitlines()[0][:200])
            continue
        if write:
            f.write_text(new, encoding="utf-8")
        else:
            print(f"===== {f.name}\n{new}")


if __name__ == "__main__":
    main(sys.argv)
