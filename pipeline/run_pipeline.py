from pathlib import Path

from pyspark.sql import SparkSession

from ingestion.reader import read_file
from profiling.profiler import profile_dataframe
from data_quality.validator import validate_dataframe

from pipeline.medallion.bronze import write_bronze
from pipeline.medallion.silver import transform_silver, write_silver
from pipeline.medallion.gold import create_gold, write_gold

INPUT_PATH = "data/input/customers.csv"

BRONZE_PATH = "data/output/bronze/customers"
SILVER_PATH = "data/output/silver/customers"
GOLD_PATH = "data/output/gold/customer_summary"


def run_pipeline(input_path: str = INPUT_PATH) -> dict:
    """
    Execute the local Bronze, Silver, and Gold pipeline.
    """

    spark = (
        SparkSession.builder.appName("LakehouseAgentPipeline")
        .master("local[2]")
        .getOrCreate()
    )

    try:
        # 1. Ingestion
        print("\n========== STEP 1: INGESTION ==========")

        if not Path(input_path).is_file():
            raise FileNotFoundError(f"Input file not found: {input_path}")

        df = read_file(spark, input_path)
        df.show()

        # 2. Profiling
        print("\n========== STEP 2: PROFILING ==========")

        profile = profile_dataframe(df)
        print(profile)

        # 3. Data quality
        print("\n========== STEP 3: DATA QUALITY ==========")

        report = validate_dataframe(df)
        print(report)

        if report["status"] != "PASSED":
            raise ValueError("Data quality validation failed. Pipeline stopped.")

        # 4. Bronze: preserve raw data
        print("\n========== STEP 4: BRONZE ==========")

        write_bronze(df, BRONZE_PATH)

        # Read the persisted Bronze data
        bronze_df = spark.read.parquet(BRONZE_PATH)

        # 5. Silver: clean Bronze data
        print("\n========== STEP 5: SILVER ==========")

        silver_df = transform_silver(bronze_df)
        write_silver(silver_df, SILVER_PATH)

        # Read the persisted Silver data
        persisted_silver_df = spark.read.parquet(SILVER_PATH)

        # 6. Gold: aggregate Silver data
        print("\n========== STEP 6: GOLD ==========")

        gold_df = create_gold(persisted_silver_df)
        write_gold(gold_df, GOLD_PATH)

        print("\n========== PIPELINE COMPLETED SUCCESSFULLY ==========")

        return {
            "status": "SUCCESS",
            "input_path": input_path,
            "profile": profile,
            "quality_report": report,
            "bronze_path": BRONZE_PATH,
            "silver_path": SILVER_PATH,
            "gold_path": GOLD_PATH,
        }

    except Exception as error:
        print(f"\nPIPELINE FAILED: {error}")

        return {"status": "FAILED", "message": str(error)}

    finally:
        spark.stop()


if __name__ == "__main__":
    result = run_pipeline()
    print("\n========== PIPELINE RESULT ==========")
    print(result)
