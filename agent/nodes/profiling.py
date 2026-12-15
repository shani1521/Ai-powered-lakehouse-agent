from pyspark.sql import SparkSession

from agent.state import AgentState
from agent.tools.profile_tool import profile_dataset


def profiling_node(state: AgentState) -> dict:
    """
    Profile the dataset using the existing profiling tool.
    """

    spark = (
        SparkSession.builder.appName("LakehouseAgentProfiling")
        .master("local[2]")
        .getOrCreate()
    )

    try:
        result = profile_dataset(spark, state["file_path"])

        if result.get("status") != "SUCCESS":
            return {
                "profiling": result,
                "error": result.get("message", "Profiling failed."),
            }

        return {"profiling": result}

    finally:
        spark.stop()
