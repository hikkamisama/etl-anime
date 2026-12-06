import copy
import importlib.util
import unittest


@unittest.skipUnless(importlib.util.find_spec("airflow"), "Requires Airflow")
class DagArgumentsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from airflow.configuration import conf
        from airflow.models import DagBag

        bag = DagBag(conf.get("core", "dags_folder"), include_examples=False)
        if bag.import_errors:
            raise AssertionError(bag.import_errors)
        cls.dag = bag.dags["anime_catalog"]

    def render_extract(self, **overrides):
        params = dict(self.dag.params)
        params.update(overrides)
        task = copy.deepcopy(self.dag.get_task("extract_raw"))
        task.render_template_fields({"params": params, "run_id": "123"})
        return task.op_kwargs

    def test_request_arguments_keep_native_types(self):
        kwargs = self.render_extract(offset=500, limit=17)
        self.assertEqual(
            kwargs,
            {
                "offset": 500,
                "limit": 17,
                "source": "api",
                "batch_id": None,
                "sample_file": None,
                "run_id": "123",
            },
        )
        self.assertIs(type(kwargs["offset"]), int)
        self.assertIs(type(kwargs["limit"]), int)

    def test_string_batch_ids_are_not_interpreted_as_python_literals(self):
        for value in ("123", "1_000", "1e3", "None", "True", "api_page"):
            with self.subTest(value=value):
                self.assertEqual(self.render_extract(batch_id=value)["batch_id"], value)

    def test_fixed_input_arguments_are_visible(self):
        kwargs = self.render_extract(source="sample", sample_file="batch_a.json")
        self.assertEqual(kwargs["source"], "sample")
        self.assertEqual(kwargs["sample_file"], "batch_a.json")
        self.assertIsNone(kwargs["batch_id"])

    def test_tasks_use_named_arguments(self):
        for task in self.dag.tasks:
            with self.subTest(task=task.task_id):
                self.assertFalse(task.op_args)
                self.assertTrue(task.op_kwargs)
        kwargs = self.dag.get_task("snapshot_history").op_kwargs
        self.assertEqual(kwargs["command"], "snapshot")
        self.assertEqual(kwargs["selection"], "image_history_scd")
