from pyspark.sql import SparkSession

from src.config import CHECKPOINT_DIR, GRAPHFRAMES_PACKAGE


def make_spark(app_name: str = "ieor4526-hn", local_cores: str = "local[2]") -> SparkSession:
    CHECKPOINT_DIR.mkdir(parents=True, exist_ok=True)
    spark = (
        SparkSession.builder.master(local_cores)
        .appName(app_name)
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "32")
        .config("spark.jars.packages", GRAPHFRAMES_PACKAGE)
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.setCheckpointDir(str(CHECKPOINT_DIR))
    return spark
