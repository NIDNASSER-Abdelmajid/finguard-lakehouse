import sys
from pyspark.sql import SparkSession


def main() -> None:
    catalog = sys.argv[1] if len(sys.argv) > 1 else "workspace"
    spark = SparkSession.builder.getOrCreate()
    print(f"[FinGuard] Connected to catalog: {catalog}")
    spark.sql(f"SHOW SCHEMAS IN {catalog}").show(truncate=False)


if __name__ == "__main__":
    main()