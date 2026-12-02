"""Изолированные проверки загрузки без Airflow, сети и базы."""

import ast
import json
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock


ROOT = Path(__file__).resolve().parents[1] / "orchestration" / "dags"


def load_task(filename, name, namespace):
    tree = ast.parse((ROOT / filename).read_text(encoding="utf-8"))
    task = next(node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef) and node.name == name)
    task.decorator_list = []
    module = ast.fix_missing_locations(ast.Module(body=[task], type_ignores=[]))
    namespace.update({"Any": object, "json": json})
    exec(compile(module, filename, "exec"), namespace)
    return namespace[name]


class Session:
    def __init__(self, pages):
        self.pages = iter(pages)
        self.headers = {}
        self.calls = []

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def close(self):
        pass

    def get(self, *args, **kwargs):
        self.calls.append(kwargs["params"].copy())
        payload = next(self.pages)
        return SimpleNamespace(status_code=200, json=lambda: payload, raise_for_status=lambda: None)


class IngestValidation(unittest.TestCase):
    def trud(self, pages):
        session = Session(pages)
        insert = Mock(side_effect=lambda rows, *_: len(rows))
        ns = {"requests": SimpleNamespace(Session=lambda: session), "API_URL": "test", "PAGE_SIZE": 2,
              "MAX_PAGES": 3, "REQUEST_TIMEOUT": 1, "SEARCH_AREA": "all", "_without_contacts": lambda x: x,
              "_insert_rows": insert, "time": SimpleNamespace(sleep=lambda _: None)}
        return load_task("trudvsem_vacancies_snapshot.py", "ingest_search", ns), session, insert

    def test_trud_missing_total_fetches_next_offset_and_deduplicates(self):
        task, session, insert = self.trud([
            {"status": 200, "results": {"vacancies": [{"id": "1"}, {"id": "2"}]}},
            {"status": 200, "results": {"vacancies": [{"id": "2"}]}},
        ])
        result = task("query", "snapshot")
        self.assertEqual([call["offset"] for call in session.calls], [0, 1])
        self.assertEqual(result["fetched"], 2)
        self.assertEqual(len(insert.call_args.args[0]), 2)

    def test_trud_rejects_null_id(self):
        task, _, insert = self.trud([{"status": 200, "results": {"vacancies": [{"id": None}]}}])
        with self.assertRaises(RuntimeError):
            task("query", "snapshot")
        insert.assert_not_called()

    def hh(self, payload):
        session = Session([payload])
        client = Mock()
        client.query.return_value.result_rows = []
        ns = {"warmup_session": lambda *_: (session, "test"), "PER_PAGE": 100, "MAX_PAGES": 1,
              "HH_ACCESS_TOKEN": "", "HH_USER_AGENT": "", "HH_API_URL": "test", "REQUEST_TIMEOUT": 1,
              "clickhouse_connect": SimpleNamespace(get_client=lambda **_: client), "CH_HOST": "test",
              "CH_PORT": 0, "CH_USER": "test", "CH_PASSWORD": "", "CH_DATABASE": "test", "INSERT_BATCH_SIZE": 500}
        return load_task("hh_vacancies_snapshot.py", "ingest_combo", ns)

    def test_hh_rejects_malformed_response(self):
        with self.assertRaises(RuntimeError):
            self.hh({"pages": 1})( {"search_text": "x", "search_area": "y", "api_params": {}}, "snapshot")

    def test_hh_rejects_null_id(self):
        with self.assertRaises(RuntimeError):
            self.hh({"pages": 1, "items": [{"id": None}]})(
                {"search_text": "x", "search_area": "y", "api_params": {}}, "snapshot")

    def test_hh_deduplicates_ids_before_insert(self):
        result = self.hh({"pages": 1, "items": [{"id": "1"}, {"id": "1"}] })(
            {"search_text": "x", "search_area": "y", "api_params": {}}, "snapshot")
        self.assertEqual(result["inserted"], 1)


if __name__ == "__main__":
    unittest.main()
