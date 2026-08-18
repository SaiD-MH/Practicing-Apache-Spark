from pyspark import SparkConf, SparkContext
import collections

conf = SparkConf().setMaster("local").setAppName("CustomerAmount")
sc = SparkContext(conf = conf)


def parseInputData(line):
    fields = line.split(',')
    cust_id = int(fields[0])
    amount = float(fields[2])

    return (cust_id , amount)





input = sc.textFile('./customer-orders.csv')


lines = input.map(parseInputData)

customer_orders = lines.reduceByKey(lambda x , y: x+y)

sorted_customers = customer_orders.sortByKey()
results = sorted_customers.collect()
for res in results:
    print(res[0] , " ----------- " , res[1])











