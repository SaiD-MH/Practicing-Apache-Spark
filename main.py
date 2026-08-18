from pyspark import SparkConf, SparkContext
import collections

conf = SparkConf().setMaster("local").setAppName("RatingsHistogram")
sc = SparkContext(conf = conf)
def mapper(val):
    values = val.split(',')
    age = int(values[2])
    friends = int(values[3])
    return (age , friends)

lines = sc.textFile("./fakefriends.csv")
people = lines.map(mapper)


rdd = people.mapValues(lambda x: (x, 1)).reduceByKey(lambda x, y: (x[0] + y[0], x[1] + y[1]))
ress = rdd.mapValues(lambda x: x[0] / x[1])
ans = ress.collect()


for res in ans:
    print ("Hala, " , res)


