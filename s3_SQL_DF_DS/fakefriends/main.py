from pyspark.sql import SparkSession
from pyspark.sql import Row

# Create a SparkSession
spark = SparkSession.builder.appName("SparkSQL").getOrCreate()



def mapper(line):

    fields = line.split(',')


    return Row(ID=int(fields[0]) ,  name=str(fields[1].encode("utf-8")), \
                age = int(fields[2]) , numFriends=int(fields[3])
)




lines = spark.sparkContext.textFile('./fakefriends.csv')


raw_data = lines.map(mapper)

schemaPeople = spark.createDataFrame(raw_data).cache()
# schemaPeople.createOrReplaceTempView("people")




# teanagers = spark.sql("SELECT * FROM PEOPLE WHERE AGE between 13 AND 19")

# for res in teanagers.collect():
#     print(res['name'])

for l in lines.collect():
    print(l)


# grouping = schemaPeople.groupBy("age").count().orderBy("age")
# grouping.show()


spark.stop()

