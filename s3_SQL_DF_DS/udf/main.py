from pyspark.sql import SparkSession
from pyspark.sql.functions import udtf, udf
from pyspark.sql.types import IntegerType
import re



@udtf(returnType="hashtag: string")
class hashtag_extractor:

    def eval(self,text):
        if text:
            hashtags = re.findall(r"#\w+", text)
            for hashtag in hashtags:
                yield (hashtag,)






@udf(returnType = IntegerType())
def count_hashs(text:str):
    if text:
        return len(re.findall(r"#\w+", text))
    return 0







# Initialize Spark session
spark = SparkSession.builder \
    .appName("Python UDTF and UDF Example") \
    .config("spark.sql.execution.pythonUDTF.enabled", "true") \
    .getOrCreate()

# Register the UDF for use in Spark SQL
spark.udf.register("count_hashs", count_hashs)

spark.udtf.register("hashtag_extractor" , hashtag_extractor)
df = spark.sql("SELECT count_hashs('#dask, #jkfs')")
df.show()


df2 = spark.sql("SELECT * FROM hashtag_extractor('I Love #Football and #Basket')")

df2.show()




data = [("Learning #AI with #ML",), ("Explore #DataScience",), ("No hashtags here",)]
df2 = spark.createDataFrame(data, ["text"])


df2.selectExpr("text" , "count_hashs(text)" , " 'A7A' as Hala").show()

df2.createOrReplaceTempView("tweets")

df3 = spark.sql("SELECT text , hashtag from tweets , LEFT JOINlateral hashtag_extractor(text) ").show()





