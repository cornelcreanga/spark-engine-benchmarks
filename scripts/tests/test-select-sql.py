#!/usr/bin/env python3
"""Escaping and workload contracts; execution semantics are checked by the probe."""
import importlib.util
import json
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location('select_runner', ROOT / 'scripts/benchmarks/run-select.py')
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


class SelectQueries(unittest.TestCase):
    def test_flat_ocsf_key_is_not_nested_variant_path(self):
        self.assertEqual(mod.variant_path('actor.process.name'), "$['actor.process.name']")
        self.assertIn("actor.process.name", mod.attr_expr('actor.process.name', True))
        self.assertNotIn('$.actor.process.name', mod.attr_expr('actor.process.name', True))

    def test_literal_escaping_preserves_regex_backslashes(self):
        self.assertEqual(mod.literal(r'\s+'), r"'\\s+'")
        self.assertEqual(mod.literal("a'b"), "'a\\'b'")

    def test_key_queries_are_explicit_and_paired(self):
        queries = json.loads((ROOT / 'sql/select/queries.json').read_text())
        self.assertEqual(len({q['id'] for q in queries}), len(queries))
        by_id = {q['id']:q['sql'] for q in queries}
        self.assertIn('{shredded_expr}', by_id['Q09'])
        self.assertIn('{residual_expr}', by_id['Q10'])
        self.assertIn('{shredded_scope}', by_id['Q09'])
        self.assertIn('{residual_scope}', by_id['Q10'])
        self.assertIn('count(*)', by_id['Q09'])
        self.assertIn('ORDER BY eventtime,eventid', by_id['Q06'])


if __name__ == '__main__':
    unittest.main()
