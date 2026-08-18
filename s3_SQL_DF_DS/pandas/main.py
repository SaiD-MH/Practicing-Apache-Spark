from pyspark.sql import SparkSession
# Must set this env variable to avoid warnings
import os
os.environ['PYARROW_IGNORE_TIMEZONE'] = '1'
import pandas as pd
import pyspark.pandas as ps  # Alias for pandas API on Spark

# Initialize Spark Session
spark = SparkSession.builder \
    .appName("Pandas Integration with PySpark") \
    .config("spark.sql.ansi.enabled", "false") \
    .config("spark.executorEnv.PYARROW_IGNORE_TIMEZONE", "1") \
    .getOrCreate()




# Create a pandas-on-Spark DataFrame
ps_df = ps.DataFrame({
    "id": [1, 2, 3, 4, 5],
    "name": ["Alice", "Bob", "Charlie", "David", "Emma"],
    "age": [25, 30, 35, 40, 45],
    "salary": [50000, 60000, 75000, 80000, 120000]
})






def old_category(age):
    if age >= 20 and age<30:
        return 'Baby'
    elif age >=30 and age<40:
        return 'Father'
    else:
        return 'GrandFather'




ps_df['age_cat'] = ps_df['age'].apply(old_category)

print(ps_df)


spark_df = ps_df.to_spark()

spark_df.show()