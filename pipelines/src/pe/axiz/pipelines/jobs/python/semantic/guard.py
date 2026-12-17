"""SQL de prueba limitado a una relación pública y expresiones de lectura conocidas."""

import json

from .model import RISK_VIEWS, VIEWS

PUBLIC_VIEWS = {**VIEWS, **RISK_VIEWS}

FUNCTIONS = {"sum", "avg", "count", "max", "min", "round", "dense_rank", "date_trunc"}
OPERATORS = {"=", "<", ">", "<=", ">=", "<>", "+", "-", "*", "/"}
NODES = {
    "SelectStmt",
    "ResTarget",
    "ColumnRef",
    "String",
    "ParamRef",
    "FuncCall",
    "RangeVar",
    "A_Expr",
    "A_Const",
    "BoolExpr",
    "SortBy",
    "NullTest",
}


def check(sql):
    from pglast.parser import ParseError, parse_sql_json

    def deny():
        raise ValueError("ACCESS_DENIED")

    if not isinstance(sql, str) or len(sql) > 8000 or "\x00" in sql:
        deny()
    try:
        items = json.loads(parse_sql_json(sql)).get("stmts", [])
    except (ParseError, RecursionError) as e:
        raise ValueError("ACCESS_DENIED") from e
    if len(items) != 1 or "SelectStmt" not in items[0]["stmt"]:
        deny()
    root = items[0]["stmt"]["SelectStmt"]
    if (
        set(root)
        - {
            "fromClause",
            "targetList",
            "whereClause",
            "groupClause",
            "sortClause",
            "limitCount",
            "limitOption",
            "op",
        }
        or root.get("op") != "SETOP_NONE"
        or len(root.get("fromClause", [])) != 1
    ):
        deny()
    relation = root["fromClause"][0].get("RangeVar", {})
    view = relation.get("relname")
    if (
        view not in PUBLIC_VIEWS
        or relation.get("schemaname") != "semantic"
        or "alias" in relation
        or "catalogname" in relation
    ):
        deny()
    limit = root.get("limitCount", {}).get("A_Const", {}).get("ival", {}).get("ival", 0)
    if not 1 <= limit <= 1000 or root.get("limitOption") != "LIMIT_OPTION_COUNT":
        raise ValueError("QUERY_BUDGET_EXCEEDED")
    fields = PUBLIC_VIEWS[view][1]

    def one(seq):
        if len(seq) != 1:
            deny()
        return seq[0].get("String", {}).get("sval")

    def walk(node, depth=0):
        if depth > 32:
            deny()
        if isinstance(node, list):
            for part in node:
                walk(part, depth + 1)
        if not isinstance(node, dict):
            return
        for key, val in node.items():
            if key[:1].isupper() and key not in NODES:
                deny()
            if key == "SelectStmt" and depth != 0:
                deny()
            if key == "ColumnRef" and one(val["fields"]) not in fields:
                deny()
            if key == "FuncCall" and (
                one(val["funcname"]) not in FUNCTIONS
                or set(val) - {"funcname", "args", "agg_distinct", "funcformat", "location", "over"}
            ):
                deny()
            if key == "A_Expr" and (
                val["kind"] not in ("AEXPR_OP", "AEXPR_NULLIF") or one(val["name"]) not in OPERATORS
            ):
                deny()
            if (
                key == "A_Const"
                and "ival" not in val
                and val.get("sval", {}).get("sval") not in ("CAPTURED", "month")
            ):
                deny()
            if key == "sortby_dir" and val == "SORTBY_USING":
                deny()
            walk(val, depth + 1)

    walk(items[0]["stmt"])
    return view
