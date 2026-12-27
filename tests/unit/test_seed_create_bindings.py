import os
import re
import unittest

import jinja2

import dbt.include.trino

HELPERS_PATH = os.path.join(
    os.path.dirname(dbt.include.trino.__file__),
    "macros",
    "materializations",
    "seeds",
    "helpers.sql",
)


class _MacroReturn(Exception):
    def __init__(self, value):
        self.value = value


def _return(value):
    raise _MacroReturn(value)


def _load_create_bindings():
    env = jinja2.Environment(extensions=["jinja2.ext.do"])
    env.globals.update(
        {
            "modules": {"re": re},
            "get_binding_char": lambda: "%s",
            "return": _return,
        }
    )
    with open(HELPERS_PATH) as f:
        module = env.from_string(f.read()).module
    macro = module.create_bindings

    def create_bindings(row, types):
        try:
            macro(row, types)
        except _MacroReturn as e:
            return e.value
        raise AssertionError("create_bindings did not return a value")

    return create_bindings


def _read_back_literal(sql_literal):
    """Parse a Trino string literal body the way Trino reads it: '' is one quote."""
    assert sql_literal.startswith("'") and sql_literal.endswith("'"), sql_literal
    body = sql_literal[1:-1]
    # A lone single quote inside the body would end the literal early.
    assert re.fullmatch(r"(?:[^']|'')*", body), sql_literal
    return body.replace("''", "'")


class TestSeedCreateBindings(unittest.TestCase):
    def setUp(self):
        self.create_bindings = _load_create_bindings()

    def _single(self, value, type_):
        values = self.create_bindings([value], [type_])
        self.assertEqual(len(values), 1)
        return values[0]

    def test_char_value_with_apostrophe_is_escaped(self):
        self.assertEqual(self._single("O'Brien", "char(10)"), (None, "CHAR 'O''Brien'"))

    def test_json_value_with_apostrophe_is_escaped(self):
        self.assertEqual(
            self._single('{"name": "O\'Brien"}', "json"),
            (None, "JSON '{\"name\": \"O''Brien\"}'"),
        )

    def test_quoted_values_read_back_as_original(self):
        for value in ["O'Brien", "a'b'c'", "'", "''", "it''s", "'''x"]:
            for type_, keyword in [
                ("char(10)", "CHAR"),
                ("json", "JSON"),
                ("varbinary", "VARBINARY"),
            ]:
                with self.subTest(value=value, type=type_):
                    binding, sql = self._single(value, type_)
                    self.assertIsNone(binding)
                    self.assertTrue(sql.startswith(keyword + " "), sql)
                    self.assertEqual(_read_back_literal(sql[len(keyword) + 1 :]), value)

    def test_value_without_quotes_is_unchanged(self):
        self.assertEqual(self._single("ghi", "char(10)"), (None, "CHAR 'ghi'"))
        self.assertEqual(
            self._single('{"k1":1,"k2":23}', "json"),
            (None, 'JSON \'{"k1":1,"k2":23}\''),
        )

    def test_interval_value_is_unchanged(self):
        self.assertEqual(
            self._single("'3' MONTH", "interval year to month"),
            (None, "INTERVAL '3' MONTH"),
        )

    def test_varchar_value_uses_binding(self):
        self.assertEqual(self._single("O'Brien", "varchar"), ("%s", "O'Brien"))
        self.assertEqual(self._single("O'Brien", "varchar(10)"), ("%s", "O'Brien"))

    def test_null_and_non_string_values_use_binding(self):
        self.assertEqual(self._single(None, "char(10)"), ("%s", None))
        self.assertEqual(self._single(None, "varchar"), ("%s", None))
        self.assertEqual(self._single(1, "integer"), ("%s", 1))
        self.assertEqual(self._single(True, "boolean"), ("%s", True))
