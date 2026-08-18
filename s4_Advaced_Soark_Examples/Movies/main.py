from pyspark.sql.types import StructType, StructField, IntegerType, LongType
from pyspark.sql import SparkSession
from pyspark.sql import Row
from pyspark.sql import functions as func

spark = SparkSession.builder.appName("SparkSQL").getOrCreate()

data_schema = StructType([
    StructField("userId" , IntegerType() , True),
    StructField("MovieId" , IntegerType() , True),
    StructField("rating" , IntegerType() , True),
    StructField("timestamp" , LongType() , True) 
    ])



movies = spark.read.option('sep','\t').schema(data_schema).csv('./movie.data')

rate_grouping = movies.groupBy('MovieId').agg(func.count(movies.MovieId).alias('CNT')).orderBy('CNT', ascending=False)

rate_grouping.show()




#movies.show()