from pyspark.sql import functions as F
from pyspark.sql.window import Window

def top_job_categories(df, limit=10):
    return (
        df.groupBy("Job Category")
          .count()
          .orderBy(F.desc("count"))
          .limit(limit)
    )

def avg_salary_by_agency_last_2_years(df):
    latest_year = df.agg(F.max("posting_year")).collect()[0][0]

    return (
        df.filter(F.col("posting_year") >= latest_year - 1)
          .groupBy("Agency")
          .agg(F.avg("avg_salary").alias("avg_salary"))
    )

def highest_salary_per_agency(df):
    window = Window.partitionBy("Agency").orderBy(F.desc("salary_to_clean"))
    return (
        df.withColumn("rn", F.row_number().over(window))
          .filter(F.col("rn") == 1)
    )
