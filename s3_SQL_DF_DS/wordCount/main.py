from pyspark.sql import SparkSession
from pyspark.sql import Row
import re

def mapper(line):
    words = re.compile(r"\W+", re.UNICODE).split(line.lower())
    return [Row(word=word) for word in words if word]
spark = SparkSession.builder.appName("SparkSQL").getOrCreate()

lines = spark.sparkContext.textFile('./book.txt')




words = lines.flatMap(mapper)


words_schema = spark.createDataFrame(words).cache()
words_schema.createOrReplaceTempView('words')




ans = spark.sql("SELECT word , count(*) from words group by word ")


for a in ans.collect():
    print(a)