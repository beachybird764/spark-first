import os
import urllib.request
from os import truncate
from venv import create

from pyspark import SparkConf, SparkContext
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

JAVA_HOME = r"C:\Users\HP\.jdks\ms-17.0.19"
HADOOP_HOME = r"C:\Users\HP\IdeaProjects\spark-first\hadoop"

os.environ["JAVA_HOME"] = JAVA_HOME
os.environ["HADOOP_HOME"] = HADOOP_HOME
os.environ["PATH"] = (
        JAVA_HOME + r"\bin;" +
        HADOOP_HOME + r"\bin;" +
        os.environ["PATH"]
)

conf = (
    SparkConf()
    .setAppName("pyspark")
    .setMaster("local[*]")
    .set("spark.driver.host", "localhost")
    .set("spark.default.parallelism", "1")
)
sc = SparkContext(conf=conf)
spark = (
    SparkSession.builder
    .appName("spark-session")
    .master("local[*]")
    .getOrCreate()
)

# 🔴Don't touch the above code🔴

"""
Scenario 1: Find employees who are getting equal salaries.

Input:
+--------+---------+--------+------+-------------------+-------+
|workerid|firstname|lastname|salary|joiningdate        |depart |
+--------+---------+--------+------+-------------------+-------+
|001     |Monika   |Arora   |100000|2014-02-20 09:00:00|HR     |
|002     |Niharika |Verma   |300000|2014-06-11 09:00:00|Admin  |
|003     |Vishal   |Singhal |300000|2014-02-20 09:00:00|HR     |
|004     |Amitabh  |Singh   |500000|2014-02-20 09:00:00|Admin  |
|005     |Vivek    |Bhati   |500000|2014-06-11 09:00:00|Admin  |
+--------+---------+--------+------+-------------------+-------+

Expected Output:
+--------+---------+--------+------+-------------------+-------+
|workerid|firstname|lastname|salary|joiningdate        |depart |
+--------+---------+--------+------+-------------------+-------+
|002     |Niharika |Verma   |300000|2014-06-11 09:00:00|Admin  |
|003     |Vishal   |Singhal |300000|2014-02-20 09:00:00|HR     |
|004     |Amitabh  |Singh   |500000|2014-02-20 09:00:00|Admin  |
|005     |Vivek    |Bhati   |500000|2014-06-11 09:00:00|Admin  |
+--------+---------+--------+------+-------------------+-------+
"""

# data = [
#     ("001", "Monika", "Arora", 100000, "2014-02-20 09:00:00", "HR"),
#     ("002", "Niharika", "Verma", 300000, "2014-06-11 09:00:00", "Admin"),
#     ("003", "Vishal", "Singhal", 300000, "2014-02-20 09:00:00", "HR"),
#     ("004", "Amitabh", "Singh", 500000, "2014-02-20 09:00:00", "Admin"),
#     ("005", "Vivek", "Bhati", 500000, "2014-06-11 09:00:00", "Admin")
# ]
#
# schema = ["emp_id", "first_name", "last_name", "salary", "join_date", "dept"]
#
# df = spark.createDataFrame(data,schema)
# df.show()
# df.createOrReplaceTempView("employees")

# # Spark SQL
# spark.sql("""
#     with cte as (
#         select count(*), salary
#         from employees
#         group by salary
#         having count(*) > 1
#     )
#     select e.*
#         from employees e
#         join cte c
#         on e.salary = c.salary
# """).show(truncate=0)

# # or
# spark.sql("""
#     select *
#     from employees e
#     where salary in (
#             select salary
#             from employees
#             group by salary
#             having count(*) > 1
#         )
# """).show(truncate=0)

# # window functions
# spark.sql("""
#     select * EXCEPT(cnt)
#     from (
#         select *,
#         count(*) over (partition by salary) as cnt
#         from employees
#     ) t
#     where cnt > 1
# """).show(truncate=0)

# # dsl query
# (
#     # df.selectExpr(
#     #     "*",
#     #     "count(*) over (partition by salary) as cnt"
#     # ).filter("cnt > 1").drop("cnt")
#
#     # df.withColumn(
#     #     "cnt",
#     #     expr("""
#     #         count(*) over (partition by salary) as cnt
#     #     """)
#     # ).filter("cnt > 1").drop("cnt")
#
# ).show(truncate=0)

"""
Scenario 2: Find the dates when the status changes from 'Ordered' to 'Dispatched'.

Input:
+-------+----------+------------+
|orderid|statusdate|status      |
+-------+----------+------------+
|1      |1-Jan     |Ordered     |
|1      |2-Jan     |Dispatched  |
|1      |3-Jan     |Dispatched  |
|1      |4-Jan     |Shipped     |
|1      |5-Jan     |Shipped     |
|1      |6-Jan     |Delivered   |
|2      |1-Jan     |Ordered     |
|2      |2-Jan     |Dispatched  |
|2      |3-Jan     |Shipped     |
+-------+----------+------------+

Expected Output:
+-------+----------+------------+
|orderid|statusdate|status      |
+-------+----------+------------+
|1      |2-Jan     |Dispatched  |
|1      |3-Jan     |Dispatched  |
|2      |2-Jan     |Dispatched  |
+-------+----------+------------+
"""
# data = [
#     (1, "1-Jan", "Ordered"),
#     (1, "2-Jan", "Dispatched"),
#     (1, "3-Jan", "Dispatched"),
#     (1, "4-Jan", "Shipped"),
#     (1, "5-Jan", "Shipped"),
#     (1, "6-Jan", "Delivered"),
#     (2, "1-Jan", "Ordered"),
#     (2, "2-Jan", "Dispatched"),
#     (2, "3-Jan", "Shipped"),
# ]
#
# schema = ["orderid", "statusdate", "status"]
#
# df = spark.createDataFrame(data, schema)
# df.show(truncate = 0)
# df.createOrReplaceTempView("orders")
#
# spark.sql("""
#           --- it's answer is complex
#           --- if asked then try to solve it using lag
#           --- or just filter by dispatched
# """).show()

"""
Scenario 3: Find the difference between the current and previous sensor reading.

Input:
+--------+-----------+-------+
|sensorid|timestamps |valuess|
+--------+-----------+-------+
|1111    |2021-01-15|10      |
|1111    |2021-01-16|15      |
|1111    |2021-01-17|30      |
|1112    |2021-01-15|10      |
|1112    |2021-01-15|20      |
|1112    |2021-01-15|30      |
+--------+----------+--------+

Expected Output:
+--------+----------+------+
|sensorid|timestamp |values|
+--------+----------+------+
|1111    |2021-01-15|5     |
|1111    |2021-01-16|15    |
|1112    |2021-01-15|10    |
|1112    |2021-01-15|10    |
+--------+----------+------+
"""

# data = [(1111, "2021-01-15", 10),
#         (1111, "2021-01-16", 15),
#         (1111, "2021-01-17", 30),
#         (1112, "2021-01-15", 10),
#         (1112, "2021-01-15", 20),
#         (1112, "2021-01-15", 30)]
#
# schema = ["sensorid", "timestamps", "valuess"]
#
# df = spark.createDataFrame(data, schema)
# df.show(truncate=0)
# df.createOrReplaceTempView("sensor")

# spark.sql("""
#       WITH cte AS (
#           SELECT sensorid, timestamps,
#           LEAD(valuess) OVER (PARTITION BY sensorid ORDER BY timestamps) - valuess AS sub_val
#           FROM sensor
#       )
#       SELECT * FROM cte
#       WHERE sub_val IS NOT NULL;
# """).show(truncate=0)

# # dsl query
# (
#     df.withColumn(
#         "sub_val",
#         expr("""
#             lead(valuess) over (partition by sensorid order by timestamps) - valuess
#         """)
#     ).filter("sub_val is not null")
# ).show(truncate=0)

"""
Scenario 4: List each unique customer along with all of their unique addresses.

Input:
+------+------------+-------+
|custid|custname    |address|
+------+------------+-------+
|1     |Mark Ray    |AB     |
|2     |Peter Smith |CD     |
|1     |Mark Ray    |EF     |
|2     |Peter Smith |GH     |
|2     |Peter Smith |CD     |
|3     |Kate        |IJ     |
+------+------------+-------+

Expected Output:
+------+------------+----------+
|custid|custname    |address   |
+------+------------+----------+
|1     |Mark Ray    |[EF, AB]  |
|2     |Peter Smith |[CD, GH]  |
|3     |Kate        |[IJ]      |
+------+------------+----------+
"""

# data = [
#     (1, "Mark Ray", "AB"),
#     (2, "Peter Smith", "CD"),
#     (1, "Mark Ray", "EF"),
#     (2, "Peter Smith", "GH"),
#     (2, "Peter Smith", "CD"),
#     (3, "Kate", "IJ")
# ]
#
# schema = ["custid", "custname", "address"]
#
# df = spark.createDataFrame(data, schema)
# df.show(truncate=False)
#
# spark.sql("""
#     select *
#     from (
#         select
#     )
# """).show()



"""
Scenario-5

Read data from the above files into DataFrames (df1 and df2).

Tasks:
1. Read the input data into DataFrames df1 and df2.
2. Display the number of partitions in df1.
3. Create a new DataFrame df3 from df1 by adding a new column 'salary' with a constant value of 1000.
4. Append df2 and df3 to create a new DataFrame df4.
5. Remove records with invalid email addresses from df4.
   - Emails containing '@' are considered valid.
6. Write df4 to the target location by partitioning on the 'salary' column.

Input:

df1
+---+----+---+-------------+
| id|name|age|        email|
+---+----+---+-------------+
|  1| abc| 31|abc@gmail.com|
|  2| def| 23| defyahoo.com|
|  3| xyz| 26|xyz@gmail.com|
|  4| qwe| 34| qwegmail.com|
|  5| iop| 24|iop@gmail.com|
+---+----+---+-------------+

df2
+---+----+---+---------------+------+
| id|name|age|          email|salary|
+---+----+---+---------------+------+
| 11| jkl| 22|  abc@gmail.com|  1000|
| 12| vbn| 33|  vbn@yahoo.com|  3000|
| 13| wer| 27|            wer|  2000|
| 14| zxc| 30|        zxc.com|  2000|
| 15| lkj| 29|lkj@outlook.com|  2000|
+---+----+---+---------------+------+

Expected Output:

+---+----+---+---------------+------+
| id|name|age|          email|salary|
+---+----+---+---------------+------+
|  1| abc| 31|  abc@gmail.com|  1000|
|  3| xyz| 26|  xyz@gmail.com|  1000|
|  5| iop| 24|  iop@gmail.com|  1000|
| 11| jkl| 22|  abc@gmail.com|  1000|
| 12| vbn| 33|  vbn@yahoo.com|  3000|
| 15| lkj| 29|lkj@outlook.com|  2000|
+---+----+---+---------------+------+
"""

# data1 = [
#     (1, "abc", 31, "abc@gmail.com"),
#     (2, "def", 23, "defyahoo.com"),
#     (3, "xyz", 26, "xyz@gmail.com"),
#     (4, "qwe", 34, "qwegmail.com"),
#     (5, "iop", 24, "iop@gmail.com")
# ]
# schema1 = ["id", "name", "age", "email"]
# df1 = spark.createDataFrame(data1, schema1)
#
# # Input data for df2
# data2 = [
#     (11, "jkl", 22, "abc@gmail.com", 1000),
#     (12, "vbn", 33, "vbn@yahoo.com", 3000),
#     (13, "wer", 27, "wer", 2000),
#     (14, "zxc", 30, "zxc.com", 2000),
#     (15, "lkj", 29, "lkj@outlook.com", 2000)
# ]
# schema2 = ["id", "name", "age", "email", "salary"]
# df2 = spark.createDataFrame(data2, schema2)
#
# df1.createOrReplaceTempView("df1")
# df2.createOrReplaceTempView("df2")
#
# df1.show()
# df2.show()
#
# print(df1.rdd.getNumPartitions())
#
# df3 = df1.withColumn("salary", expr("1000"))
# df3.show()
#
# df4 = df3.union(df2)
# df4.show()
#
# df4 = df4.filter(" email like '%@%' ")
# df4.show()
#
# output_path = "file:///S:/writefile/new_file"
#
# df4.write.mode("overwrite").partitionBy("salary").parquet(output_path)

"""
Scenario-6

For employees with salary greater than 10000, assign the designation as 'Manager';
otherwise assign the designation as 'Employee'.

Input:

+-----+----+------+
|empid|name|salary|
+-----+----+------+
|    1|   a| 10000|
|    2|   b|  5000|
|    3|   c| 15000|
|    4|   d| 25000|
|    5|   e| 50000|
|    6|   f|  7000|
+-----+----+------+

Expected Output:

+-----+----+------+-----------+
|empid|name|salary|Designation|
+-----+----+------+-----------+
|    1|   a| 10000|   Employee|
|    2|   b|  5000|   Employee|
|    3|   c| 15000|    Manager|
|    4|   d| 25000|    Manager|
|    5|   e| 50000|    Manager|
|    6|   f|  7000|   Employee|
+-----+----+------+-----------+
"""

# data = [
#     (1, "a", 10000),
#     (2, "b", 5000),
#     (3, "c", 15000),
#     (4, "d", 25000),
#     (5, "e", 50000),
#     (6, "f", 7000)
# ]
# columns = ["empid", "name", "salary"]
# df = spark.createDataFrame(data, columns)
# df.show()
#
# df = df.withColumn(
#     "designation",
#     expr("""
#         case
#             when salary > 10000 then 'Manager' else 'Employee'
#         end
#     """)
# )
#
# df.show(truncate=0)

"""
Scenario-7
    find the product(s) with the highest quantity sold in each year.

Input:

+-------+----------+----+--------+-----+
|sale_id|product_id|year|quantity|price|
+-------+----------+----+--------+-----+
|      1|       100|2010|      25| 5000|
|      2|       100|2011|      16| 5000|
|      3|       100|2012|       8| 5000|
|      4|       200|2010|      10| 9000|
|      5|       200|2011|      15| 9000|
|      6|       200|2012|      20| 7000|
|      7|       300|2010|      20| 7000|
|      8|       300|2011|      18| 7000|
|      9|       300|2012|      20| 7000|
+-------+----------+----+--------+-----+

Expected Output:

+-------+----------+----+--------+-----+
|sale_id|product_id|year|quantity|price|
+-------+----------+----+--------+-----+
|      6|       200|2012|      20| 7000|
|      9|       300|2012|      20| 7000|
|      1|       100|2010|      25| 5000|
|      8|       300|2011|      18| 7000|
+-------+----------+----+--------+-----+
"""

# data = [
#     (1, 100, 2010, 25, 5000),
#     (2, 100, 2011, 16, 5000),
#     (3, 100, 2012, 8, 5000),
#     (4, 200, 2010, 10, 9000),
#     (5, 200, 2011, 15, 9000),
#     (6, 200, 2012, 20, 7000),
#     (7, 300, 2010, 20, 7000),
#     (8, 300, 2011, 18, 7000),
#     (9, 300, 2012, 20, 7000)
# ]
# columns = ["sale_id", "product_id", "years", "quantity", "price"]
# df = spark.createDataFrame(data, columns)
# df.show()
# df.createOrReplaceTempView("sales")

# spark.sql("""
#     select * EXCEPT(rnk)
#     from (
#         select *,
#         dense_rank() over (partition by years order by quantity desc) as rnk
#         from sales
#     ) t
#     where rnk = 1
# """).show(truncate=0)

# (
#     df.withColumn(
#         "rnk",
#         expr("""
#             dense_rank() over (partition by  years order by quantity desc)
#         """)
#     ).filter("rnk = 1").drop("rnk")
# ).show(truncate=0)

"""
Scenario-8

Input:

+--------+
|   teams|
+--------+
|   India|
|Pakistan|
|SriLanka|
+--------+

Expected Output:

+--------------------+
|             matches|
+--------------------+
|   India Vs Pakistan|
|   India Vs SriLanka|
|Pakistan Vs SriLanka|
+--------------------+
"""

# data = [
#     ("India",),
#     ("Pakistan",),
#     ("SriLanka",)
# ]
# columns = ["teams"]
# df = spark.createDataFrame(data, columns)
# df.show()
#
# df1 = df.withColumnRenamed("teams","team1")
# # df1.show()
# df2 = df.withColumnRenamed("teams","team2")
# # df2.show()
#
# (
#     df1.crossJoin(df2)
#     .filter(" team1 > team2 ")
#     .withColumn(
#         "matches",
#         expr("""
#             concat(team2, ' Vs ', team1)
#         """)
#     )
#     .drop("team1","team2")
# ).show(truncate=0)

"""
Scenario-9

Write Spark code to find the name(s) of the participant(s) who have achieved
Rank = 1 the maximum number of times.

Input:

+----+---------------+
|name|           rank|
+----+---------------+
|   a|   [1, 1, 1, 3]|
|   b|   [1, 2, 3, 4]|
|   c|[1, 1, 1, 1, 4]|
|   d|            [3]|
+----+---------------+

Expected Output:

+----+
|name|
+----+
|   c|
+----+
"""

# data = [
#     ("a", [1, 1, 1, 3]),
#     ("b", [1, 2, 3, 4]),
#     ("c", [1, 1, 1, 1, 4]),
#     ("d", [3])
# ]
#
# schema = StructType([
#     StructField("name", StringType(), True),
#     StructField("rank", ArrayType(IntegerType()), True)
# ])
# df = spark.createDataFrame(data, schema)
# df.show(truncate=False)
# df.printSchema()
#
# (
#     df.
# ).show(truncate=0)

"""
Scenerio-10

Input :-
+-----+-------------+-------------+
|empid|commissionamt|monthlastdate|
+-----+-------------+-------------+
|    1|          300|  31-Jan-2021|
|    1|          400|  28-Feb-2021|
|    1|          200|  31-Mar-2021|
|    2|         1000|  31-Oct-2021|
|    2|          900|  31-Dec-2021|
+-----+-------------+-------------+

Expected Output :-
+-----+-------------+-------------+
|empid|commissionamt|monthlastdate|
+-----+-------------+-------------+
|    1|          200|  31-Mar-2021|
|    2|          900|  31-Dec-2021|
+-----+-------------+-------------+
"""

data = [
    (1, 300, "31-Jan-2021"),
    (1, 400, "28-Feb-2021"),
    (1, 200, "31-Mar-2021"),
    (2, 1000, "31-Oct-2021"),
    (2, 900, "31-Dec-2021")
]
columns = ["empid", "commissionamt", "monthlastdate"]
df = spark.createDataFrame(data, columns)
df.show(truncate=False)

(
    df.withColumn
).show("False")

















