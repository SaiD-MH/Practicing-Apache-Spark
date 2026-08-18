from pyspark.sql import SparkSession

from pyspark.sql.functions import avg



spark = SparkSession.builder.appName("SparkSQL").getOrCreate()


people = spark.read.option('header' , 'true').option('inferSchema' , 'true').csv('fakefriends-header.csv')





# way 1
people.createOrReplaceTempView('people')

res = spark.sql(" SELECT age , avg(friends) FROM people group by age order by age")






for r in res.collect():
    print(r)



# way2:


people.groupBy('age').agg(avg(people.friends).alias('KOLA')).orderBy('age').show()

