from pyspark.sql import SparkSession
from pyspark.sql import Row
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType
from pyspark.sql import functions as func



spark = SparkSession.builder.appName("SparkSQL").getOrCreate()



order_schema = StructType([
    StructField("customer_id" , IntegerType() , True),
    StructField("order_id" , IntegerType() , True),
    StructField("amount" , FloatType() , True)
])


df = spark.read.schema(order_schema).csv('./customer-orders.csv')

#way1

df.createOrReplaceTempView('orders')

amt_per_cust = spark.sql("SELECT customer_id , SUM(amount)as amount from orders group by customer_id order by customer_id").collect()

for r in amt_per_cust:
    print(r)

#way2

cust_amount = df.groupBy(df.customer_id).agg(func.round(func.sum(df.amount) , 2)).orderBy(df.customer_id).show()







spark.stop()

