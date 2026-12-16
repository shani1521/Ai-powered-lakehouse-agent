import json
import tempfile
import unittest
from pathlib import Path

from agent.tools.execution_logger import (
    write_execution_log,
    read_execution_log,
)


class TestExecutionLogger(unittest.TestCase):

    def test_writes_execution_record(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            record = {
                "pipeline_name": "customer_pipeline",
                "status": "SUCCESS",
                "duration_seconds": 12.5,
                "layers": {
                    "bronze": "SUCCESS",
                    "silver": "SUCCESS",
                    "gold": "SUCCESS",
                },
            }

            log_path = write_execution_log(
                run_id="test_run_001",
                record=record,
                log_directory=temp_dir,
            )

            path = Path(log_path)
            self.assertTrue(path.exists())

            with path.open("r", encoding="utf-8") as file:
                saved_record = json.load(file)

            self.assertEqual(saved_record["run_id"], "test_run_001")
            self.assertEqual(saved_record["status"], "SUCCESS")
            self.assertEqual(saved_record["duration_seconds"], 12.5)
            self.assertEqual(saved_record["layers"]["gold"], "SUCCESS")
            self.assertIn("logged_at", saved_record)

    def test_reads_saved_execution_record(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            original = {
                "pipeline_name": "customer_pipeline",
                "status": "SUCCESS",
                "duration_seconds": 12.5,
            }

            write_execution_log(
                run_id="test_run_002",
                record=original,
                log_directory=temp_dir,
            )

            saved = read_execution_log(
                run_id="test_run_002",
                log_directory=temp_dir,
            )

            self.assertEqual(saved["run_id"], "test_run_002")
            self.assertEqual(saved["status"], "SUCCESS")
            self.assertEqual(saved["duration_seconds"], 12.5)

    def test_rejects_invalid_run_id(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            with self.assertRaises(ValueError):
                write_execution_log(
                    run_id="",
                    record={"status": "SUCCESS"},
                    log_directory=temp_dir,
                )

    def test_missing_log_raises_error(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            with self.assertRaises(FileNotFoundError):
                read_execution_log(
                    run_id="missing_run",
                    log_directory=temp_dir,
                )


if __name__ == "__main__":
    unittest.main()
