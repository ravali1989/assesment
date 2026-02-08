from src.pipeline import load_data, clean_data, feature_engineering

def test_clean_data_removes_invalid_salaries(spark):
    df = load_data(spark, "dataset/nyc-jobs.csv")
    clean_df = clean_data(df)

    assert clean_df.filter(clean_df.salary_to_clean <= clean_df.salary_from_clean).count() == 0

def test_feature_engineering_columns(spark):
    df = load_data(spark, "dataset/nyc-jobs.csv")
    fe_df = feature_engineering(clean_data(df))

    for col_name in ["posting_year", "avg_salary", "log_avg_salary", "degree_level"]:
        assert col_name in fe_df.columns
