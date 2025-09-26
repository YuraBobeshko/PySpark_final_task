from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.functions import date_format

spark = SparkSession.builder.appName("first").getOrCreate()
logs_df = spark.read.csv("./web_server_logs.csv", header=True, inferSchema=True)

# Group the data by IP and count the number of requests for each IP,
# displaying the 10 most active IPs. The output format is as shown in the screenshot below.
print("Top 10 most active IPs: ")
logs_df.groupby("ip").agg({"ip": "count"}).withColumnRenamed(
    "count(ip)", "request_count"
).sort("request_count", ascending=False).show(10)


# 2. Group the data by HTTP method and count the number of requests for each method.
print("Request count by HTTP method: ")
logs_df.groupby("method").agg({"method": "count"}).withColumnRenamed(
    "count(method)", "method_count"
).sort("method_count", ascending=False).show()


# 3. Filter and count the number of requests with a 404 response code.
count = logs_df.filter(logs_df["response_code"] == 404).count()
print("number of 404 responses: ", count)


# 4. Group the data by date and sum up the size of the responses, then sort by date.
print("Request count by HTTP method: ")
logs_df.groupby(date_format(col("timestamp"), "yyyy-MM-dd").alias("date")).agg(
    {"response_size": "sum"}
).withColumnRenamed("sum(response_size)", "total_response_size").show()
