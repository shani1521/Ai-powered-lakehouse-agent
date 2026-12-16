import unittest

from agent.nodes.generator import generator_node


def make_state(request):
    return {
        "user_request": request,
        "inspection": {
            "status": "SUCCESS",
            "file_name": "customers.csv",
            "file_format": "csv",
        },
        "profiling": {
            "status": "SUCCESS",
            "profile": {
                "row_count": 5,
                "column_count": 4,
                "columns": {
                    "customer_id": {"data_type": "int"},
                    "name": {"data_type": "string"},
                    "age": {"data_type": "int"},
                    "country": {"data_type": "string"},
                },
            },
        },
        "quality": {
            "status": "SUCCESS",
            "quality_report": {
                "total_rows": 5,
                "duplicate_rows": 0,
                "status": "PASSED",
            },
        },
    }


class TestGenerator(unittest.TestCase):

    def generate(self, request):
        result = generator_node(make_state(request))

        self.assertNotIn(
            "error",
            result,
            f"Generator returned an error: {result.get('error')}",
        )

        spec = result["pipeline_spec"]
        return spec

    def silver_operations(self, spec):
        return spec["layers"]["silver"]["operations"]

    def gold_aggregation(self, spec):
        operations = spec["layers"]["gold"]["operations"]

        return next(
            operation
            for operation in operations
            if isinstance(operation, dict) and operation.get("name") == "aggregate_data"
        )["parameters"]

    def test_customer_pipeline(self):
        spec = self.generate("""
            Remove duplicate records.
            Remove rows with missing country.
            Trim whitespace.
            Standardize country names.
            Remove invalid ages between 0 and 120.
            Calculate customer count and average age by country.
            """)

        silver = self.silver_operations(spec)

        names = [op if isinstance(op, str) else op.get("name") for op in silver]

        self.assertIn("remove_duplicates", names)
        self.assertIn("remove_nulls", names)
        self.assertIn("trim_string_columns", names)
        self.assertIn("standardize_categorical_column", names)
        self.assertIn("validate_numeric_range", names)

        age_check = next(
            op
            for op in silver
            if isinstance(op, dict) and op.get("name") == "validate_numeric_range"
        )

        self.assertEqual(age_check["parameters"]["column"], "age")
        self.assertEqual(age_check["parameters"]["minimum"], 0)
        self.assertEqual(age_check["parameters"]["maximum"], 120)

        gold = self.gold_aggregation(spec)

        self.assertEqual(gold["group_by_columns"], ["country"])

        aggregations = gold["aggregations"]

        self.assertEqual(
            aggregations["average_age"],
            {"column": "age", "function": "avg"},
        )

        self.assertEqual(
            aggregations["total_records"],
            {"column": "customer_id", "function": "count"},
        )

    def test_missing_average_requirement_is_generated(self):
        spec = self.generate("Calculate average age by country.")

        gold = self.gold_aggregation(spec)

        self.assertEqual(
            gold["aggregations"]["average_age"]["function"],
            "avg",
        )

    def test_sum_requirement(self):
        spec = self.generate("Calculate sum of customer ages by country.")

        gold = self.gold_aggregation(spec)

        self.assertTrue(
            any(item["function"] == "sum" for item in gold["aggregations"].values())
        )

    def test_minimum_requirement(self):
        spec = self.generate("Calculate minimum age by country.")

        gold = self.gold_aggregation(spec)

        self.assertTrue(
            any(item["function"] == "min" for item in gold["aggregations"].values())
        )

    def test_maximum_requirement(self):
        spec = self.generate("Calculate maximum age by country.")

        gold = self.gold_aggregation(spec)

        self.assertTrue(
            any(item["function"] == "max" for item in gold["aggregations"].values())
        )

    def test_total_age_wording(self):
        spec = self.generate("Calculate the total age by country.")
        gold = self.gold_aggregation(spec)

        self.assertEqual(
            gold["aggregations"]["total_age"]["function"],
            "sum",
        )

    def test_mean_age_wording(self):
        spec = self.generate("Find the mean age for each country.")
        gold = self.gold_aggregation(spec)

        self.assertEqual(
            gold["aggregations"]["average_age"]["function"],
            "avg",
        )

    def test_average_age_wording(self):
        spec = self.generate("Show the average age per country.")
        gold = self.gold_aggregation(spec)

        self.assertEqual(
            gold["aggregations"]["average_age"]["function"],
            "avg",
        )

    def test_oldest_customer_wording(self):
        spec = self.generate("Find the oldest customer in each country.")
        gold = self.gold_aggregation(spec)

        self.assertEqual(
            gold["aggregations"]["maximum_age"]["function"],
            "max",
        )

    def test_youngest_customer_wording(self):
        spec = self.generate("Find the youngest customer in each country.")
        gold = self.gold_aggregation(spec)

        self.assertEqual(
            gold["aggregations"]["minimum_age"]["function"],
            "min",
        )

    def test_grouping_phrase_variants(self):
        requests = [
            "Calculate average age by country.",
            "Calculate average age per country.",
            "Calculate average age for each country.",
            "Calculate average age in each country.",
        ]

        for request in requests:
            with self.subTest(request=request):
                spec = self.generate(request)
                gold = self.gold_aggregation(spec)

                self.assertEqual(
                    gold["group_by_columns"],
                    ["country"],
                    msg=f"Incorrect grouping for: {request}",
                )


if __name__ == "__main__":
    unittest.main(verbosity=2)
