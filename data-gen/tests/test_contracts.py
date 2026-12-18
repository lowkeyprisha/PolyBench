"""The generator agrees with the Phase 1 schema files and configuration it loads into."""

from __future__ import annotations

import json
import re
import shutil
import subprocess
from datetime import datetime

import bson
import pytest
from bson.codec_options import CodecOptions
from polybench_common.domain import COLUMNS, FIXED_LENGTHS, MAX_LENGTHS, PRIMARY_KEYS
from polybench_common.settings import DEFAULTS, parse_env_file

from datagen.loaders.mysql import load_statement
from datagen.loaders.postgres import copy_statement

SQL_FILES = ("10_core_tables.sql", "20_orders.baseline.sql", "20_orders.optimized.sql")
NOT_COLUMNS = {"CONSTRAINT", "PRIMARY", "CHECK", "KEY", "INDEX", "UNIQUE", "PARTITION", "FOREIGN"}


def ddl_columns(sql: str) -> dict[str, list[tuple[str, str]]]:
    """table -> [(column, type)] from CREATE TABLE statements (one column per line)."""
    tables: dict[str, list[tuple[str, str]]] = {}
    for m in re.finditer(r"CREATE TABLE\s+(\w+)\s*\((.*?)\n\)", sql, re.S):
        cols = []
        for line in m.group(2).splitlines():
            parts = line.strip().rstrip(",").split()
            if len(parts) >= 2 and parts[0] not in NOT_COLUMNS and re.fullmatch(r"[a-z_]+", parts[0]):
                cols.append((parts[0], parts[1].upper()))
        tables[m.group(1)] = cols
    return tables


@pytest.mark.parametrize("engine", ["postgres", "mysql"])
@pytest.mark.parametrize("ddl_file", SQL_FILES)
def test_columns_match_sql_ddl(repo, engine, ddl_file):
    tables = ddl_columns((repo / "infra" / "schemas" / engine / ddl_file).read_text(encoding="utf-8"))
    assert tables, ddl_file
    for table, cols in tables.items():
        if table == "polybench_meta":
            continue
        assert [c for c, _ in cols] == list(COLUMNS[table]), f"{engine}/{ddl_file}: {table}"
        types = dict(cols)
        for (t, c), limit in MAX_LENGTHS.items():
            if t == table and types[c].startswith("VARCHAR"):
                assert types[c] == f"VARCHAR({limit})", f"{engine} {t}.{c}"
        for (t, c), length in FIXED_LENGTHS.items():
            if t == table:
                assert types[c] == f"CHAR({length})", f"{engine} {t}.{c}"


def test_primary_keys_match_ddl(repo):
    sql = (repo / "infra" / "schemas" / "postgres" / "20_orders.baseline.sql").read_text(encoding="utf-8")
    assert "PRIMARY KEY (order_id)" in sql
    assert PRIMARY_KEYS["orders"] == ("order_id",)
    assert PRIMARY_KEYS["order_items"] == ("order_id", "line_no")


def test_settings_defaults_match_env_example(repo):
    example = parse_env_file(repo / ".env.example")
    assert example == DEFAULTS


def test_bulk_statements():
    assert copy_statement("order_items") == (
        "COPY order_items (order_id, line_no, product_id, quantity, unit_price_cents) FROM STDIN WITH (FORMAT csv)")
    sql = load_statement("inventory_ledger")
    assert "(ledger_id, product_id, @order_id, delta, reason, created_at)" in sql
    assert sql.endswith("SET order_id = NULLIF(@order_id, '')")
    assert "ESCAPED BY ''" in sql and "OPTIONALLY ENCLOSED BY '\"'" in sql
    assert load_statement("users").endswith("tier, created_at)")  # no SET clause without NULLable columns


# ---- MongoDB $jsonSchema validators, evaluated from infra/schemas/mongo/schema.js ----

_EXTRACT = r"""
const fs = require('fs');
const src = fs.readFileSync(process.argv[1], 'utf8');
const start = src.indexOf('// ---- shared JSON-schema fragments');
const end = src.indexOf('// ---- per-profile secondary indexes');
if (start < 0 || end < 0) { throw new Error('validator markers not found in schema.js'); }
const VALIDATORS = new Function(src.slice(start, end) + '\nreturn VALIDATORS;')();
process.stdout.write(JSON.stringify(VALIDATORS));
"""


@pytest.fixture(scope="module")
def validators(repo):
    node = shutil.which("node")
    if node is None:
        pytest.skip("node is not installed (needed to evaluate schema.js)")
    out = subprocess.run([node, "-e", _EXTRACT, str(repo / "infra" / "schemas" / "mongo" / "schema.js")],
                         capture_output=True, text=True, check=True)
    return json.loads(out.stdout)


def bson_type(value) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int" if -(2**31) <= value < 2**31 else "long"
    if isinstance(value, str):
        return "string"
    if isinstance(value, datetime):
        return "date"
    if isinstance(value, dict):
        return "object"
    if isinstance(value, list):
        return "array"
    if isinstance(value, float):
        return "double"
    raise TypeError(type(value))


def violations(value, schema: dict, path: str = "$") -> list[str]:
    """Evaluates the $jsonSchema subset used by schema.js."""
    out = []
    if "bsonType" in schema:
        allowed = schema["bsonType"] if isinstance(schema["bsonType"], list) else [schema["bsonType"]]
        if bson_type(value) not in allowed:
            return [f"{path}: {bson_type(value)} not in {allowed}"]
    if "enum" in schema and value not in schema["enum"]:
        out.append(f"{path}: {value!r} not in enum")
    if "not" in schema and not violations(value, schema["not"], path):
        out.append(f"{path}: matches a forbidden schema")
    if "minimum" in schema and value < schema["minimum"]:
        out.append(f"{path}: {value} < {schema['minimum']}")
    if "maximum" in schema and value > schema["maximum"]:
        out.append(f"{path}: {value} > {schema['maximum']}")
    if "minLength" in schema and len(value) < schema["minLength"]:
        out.append(f"{path}: shorter than {schema['minLength']}")
    if "maxLength" in schema and len(value) > schema["maxLength"]:
        out.append(f"{path}: longer than {schema['maxLength']}")
    if isinstance(value, dict):
        out += [f"{path}.{k}: missing" for k in schema.get("required", []) if k not in value]
        for key, sub in schema.get("properties", {}).items():
            if key in value:
                out += violations(value[key], sub, f"{path}.{key}")
    if isinstance(value, list):
        if len(value) < schema.get("minItems", 0):
            out.append(f"{path}: fewer than {schema['minItems']} items")
        if "items" in schema:
            for i, item in enumerate(value):
                out += violations(item, schema["items"], f"{path}[{i}]")
    return out


def test_validator_evaluator_catches_violations(validators):
    bad = {"_id": 1, "product_id": 2, "order_id": "x", "delta": 0, "reason": "theft", "created_at": "today"}
    problems = violations(bad, validators["inventory_ledger"])
    assert len(problems) == 4  # order_id type, delta 0, reason enum, created_at type


def test_every_generated_document_passes_its_validator(dataset, validators):
    options = CodecOptions(tz_aware=True)
    for coll, docs in dataset.bson.items():
        schema = validators[coll]
        for raw in docs:
            doc = bson.decode(raw, codec_options=options)
            problems = violations(doc, schema)
            assert not problems, f"{coll} {doc['_id']}: {problems[:3]}"
