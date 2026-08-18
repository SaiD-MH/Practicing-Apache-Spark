from pyspark.sql import SparkSession
from pyspark.sql import Row




def mapper(line):
    fields = line.split(',')
    return Row(stationId=str(fields[0]) , type=str(fields[2]) , temp=float(fields[3]))

spark = SparkSession.builder.appName("SparkSQL").getOrCreate()


lines = spark.sparkContext.textFile('1800.csv')


temps = lines.map(mapper)


temp_schema =  spark.createDataFrame(temps).cache()
temp_schema.createOrReplaceTempView('temp')



answer = spark.sql("SELECT min(temp) , max(temp) FROM temp WHERE type like '%MIN%' or type like '%MAX%'").collect()

for r in answer:
    print(r)






