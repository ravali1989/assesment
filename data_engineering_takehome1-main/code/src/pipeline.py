from pyspark.sql.functions import (
    col, trim, lower, regexp_replace, expr,
    try_to_timestamp, year, log1p, when
)

def load_data(spark, path):
    return (
        spark.read
             .option("header", True)
             .option("inferSchema", True)
             .csv(path)
    )

def clean_data(df):
    return (
        df
        .withColumn(
            "salary_from_clean",
            expr("try_cast(regexp_replace(`Salary Range From`, '[^0-9.]', '') as double)")
        )
        .withColumn(
            "salary_to_clean",
            expr("try_cast(regexp_replace(`Salary Range To`, '[^0-9.]', '') as double)")
        )
        .withColumn("Agency", trim(col("Agency")))
        .withColumn("Job Category", trim(col("Job Category")))
        .filter(
            col("salary_from_clean").isNotNull() &
            col("salary_to_clean").isNotNull() &
            (col("salary_to_clean") > col("salary_from_clean"))
        )
    )

def feature_engineering(df):
    return (
        df
        .withColumn("posting_ts", try_to_timestamp(col("Posting Date")))
        .withColumn("posting_year", year(col("posting_ts")))
        .withColumn("avg_salary",
            (col("salary_from_clean") + col("salary_to_clean")) / 2
        )
        .withColumn("log_avg_salary", log1p(col("avg_salary")))
        .withColumn(
            "degree_level",
            when(col("Minimum Qual Requirements").rlike("PhD"), "PhD")
            .when(col("Minimum Qual Requirements").rlike("Master"), "Masters")
            .when(col("Minimum Qual Requirements").rlike("Bachelor"), "Bachelors")
            .otherwise("Other")
        )
    )
