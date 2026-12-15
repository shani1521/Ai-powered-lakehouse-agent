from pyspark.sql import SparkSession

from agent.state import AgentState
from agent.tools.quality_tool import validate_dataset


def quality_node(state: AgentState) -> dict:
    """
    Validate the dataset using the existing data quality tool.
    """

    spark = (
        SparkSession.builder.appName("LakehouseAgentQuality")
        .master("local[2]")
        .getOrCreate()
    )

    try:
        result = validate_dataset(spark, state["file_path"])

        if result.get("status") != "SUCCESS":
            return {
                "quality": result,
                "error": result.get("message", "Data quality validation failed."),
            }

        return {"quality": result}

    finally:
        spark.stop()
