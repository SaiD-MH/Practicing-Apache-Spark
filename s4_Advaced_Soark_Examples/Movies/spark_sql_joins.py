from pyspark.sql.types import StructType, StructField, IntegerType, LongType , StringType
from pyspark.sql import SparkSession
from pyspark.sql import Row
from pyspark.sql import functions as func

def mapper(line):

    fields = line.split('|')
    return (Row(id = int(fields[0]) , name=str(fields[1])  ))



spark = SparkSession.builder.appName("SparkSQL").getOrCreate()

data_schema = StructType([
    StructField("userId" , IntegerType() , True),
    StructField("MovieId" , IntegerType() , True),
    StructField("rating" , IntegerType() , True),
    StructField("timestamp" , LongType() , True) 
    ])

names_schema = StructType([
    
    StructField("MovieId" , IntegerType() , True),
    StructField("name" , StringType() , True) 
    ])


movies = spark.read.option('sep','\t').schema(data_schema).csv('./movie.data')

movies_rdd = spark.sparkContext.textFile('./u.item')

movies_name_rdd = movies_rdd.map(mapper)



movies_name_df = spark.createDataFrame(movies_name_rdd)
movies_name_df.createOrReplaceTempView('movies_name')



rate_grouping = movies.groupBy('MovieId').agg(func.count(movies.MovieId).alias('CNT')).orderBy('CNT', ascending=False)

rate_grouping.createOrReplaceTempView("ratings")



result = spark.sql("SELECT r.MovieId , mn.name , r.CNT FROM ratings r inner join movies_name mn on r.movieId = mn.id ORDER BY CNT DESC").show()

