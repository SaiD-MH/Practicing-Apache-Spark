from pyspark import SparkConf, SparkContext
import collections
import re

def normalizeWords(text):
    return re.compile(r'\W+', re.UNICODE).split(text.lower())

conf = SparkConf().setMaster("local").setAppName("MinTemp")
sc = SparkContext(conf = conf)




lines = sc.textFile('./book.txt')

words = lines.flatMap(normalizeWords)


counter_words = words.map(lambda x : (x , 1)).reduceByKey(lambda x, y: y+x)
filped_rdd =counter_words.map(lambda x : (x[1] , x[0]) ) # count , word
sorted = filped_rdd.sortByKey()



xx=sorted.collect()


for res in xx:
    print(res[0])







