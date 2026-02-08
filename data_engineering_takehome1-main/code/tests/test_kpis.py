from src.pipeline import load_data, clean_data, feature_engineering
from src.kpis import top_job_categories, avg_salary_by_agency_last_2_years

def test_top_categories_not_empty(spark):
    df = feature_engineering(clean_data(load_data(spark, "dataset/nyc-jobs.csv")))
    result = top_job_categories(df)

    assert result.count() > 0

def test_avg_salary_last_2_years_positive(spark):
    df = feature_engineering(clean_data(load_data(spark, "dataset/nyc-jobs.csv")))
    result = avg_salary_by_agency_last_2_years(df)

    assert result.filter(result.avg_salary <= 0).count() == 0
from src.pipeline import load_data, clean_data, feature_engineering
from src.kpis import highest_salary_per_agency

def test_highest_salary_per_agency_unique(spark):
    df = feature_engineering(
        clean_data(
            load_data(spark, "dataset/nyc-jobs.csv")
        )
    )

    result = highest_salary_per_agency(df)

    
    agency_count = df.select("Agency").distinct().count()
    assert result.count() == agency_count
