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
Question:
You are given a table named `hospital` that stores the entry ('in') and exit
('out') records of employees.

Write an SQL query to find the total number of people who are currently
inside the hospital.

Rules:
- If an employee has more 'in' records than 'out' records, they are considered inside.
- If an employee has equal numbers of 'in' and 'out' records, they are not inside.
- Ignore employees who have only an 'out' record without a matching 'in'.

Input:

hospital

+--------+--------+---------------------+
| emp_id | action | time                |
+--------+--------+---------------------+
| 1      | in     | 2019-12-22 09:00:00 |
| 1      | out    | 2019-12-22 09:15:00 |
| 2      | in     | 2019-12-22 09:00:00 |
| 2      | out    | 2019-12-22 09:15:00 |
| 2      | in     | 2019-12-22 09:30:00 |
| 3      | in     | 2019-12-22 09:00:00 |
| 3      | out    | 2019-12-22 09:30:00 |
| 3      | in     | 2019-12-22 09:45:00 |
| 4      | in     | 2019-12-22 09:45:00 |
| 5      | out    | 2019-12-22 09:40:00 |
+--------+--------+---------------------+

Expected Output:

+---------------+
| people_inside |
+---------------+
| 3             |
+---------------+

Explanation:
Employees 2, 3, and 4 are currently inside the hospital.
Employee 1 has already left, and employee 5 has no matching 'in' record.
"""

# data = [
#     (1, "in",  "2019-12-22 09:00:00"),
#     (1, "out", "2019-12-22 09:15:00"),
#     (2, "in",  "2019-12-22 09:00:00"),
#     (2, "out", "2019-12-22 09:15:00"),
#     (2, "in",  "2019-12-22 09:30:00"),
#     (3, "in",  "2019-12-22 09:00:00"),
#     (3, "out", "2019-12-22 09:30:00"),
#     (3, "in",  "2019-12-22 09:45:00"),
#     (4, "in",  "2019-12-22 09:45:00"),
#     (5, "out", "2019-12-22 09:40:00"),
# ]
# df = spark.createDataFrame(
#     data,
#     ["emp_id", "action", "timess"]
# )
# df.show(truncate=False)
# df.createOrReplaceTempView("df")
#
# (
#     df.withColumn(
#         "rnk",
#         expr("""
#             dense_rank() over (partition by emp_id order by timess desc)
#         """)
#     )
#     .filter(" rnk = 1 and action = 'in' ")
#     .drop("rnk")
#     .selectExpr("count(*) as people_inside")
# ).show(truncate=0)
#
# spark.sql("""
#     select emp_id, action, timess
#     from df
#     order by emp_id, timess desc
#     limit 1
# """).show()


"""
Question:

Input Table:
+-----+------+--------+
| pid | keys | values |
+-----+------+--------+
|  1  | id   | 1001   |
|  1  | name | adi    |
|  2  | id   | 1002   |
|  2  | name | vas    |
|  3  | id   | 1003   |
+-----+------+--------+

Write a query (or program) to transform the key-value rows into a tabular format where:
- Each unique `pid` appears only once.
- The key `id` becomes the `id` column.
- The key `name` becomes the `name` column.
- If a key is missing for a `pid`, display NULL for that column.

Expected Output:
+-----+------+------+
| pid |  id  | name |
+-----+------+------+
|  1  | 1001 | adi  |
|  2  | 1002 | vas  |
|  3  | 1003 | NULL |
+-----+------+------+

Your solution should pivot the key-value pairs into columns based on the `keys` field.
"""

# data = [
#     (1, "id", "1001"),
#     (1, "name", "adi"),
#     (2, "id", "1002"),
#     (2, "name", "vas"),
#     (3, "id", "1003")
# ]
#
# columns = ["pid", "keys", "values"]
# df = spark.createDataFrame(data, columns)
# df.show()
#
# (
#     df.groupBy("pid")
#     .pivot("keys")
#     .agg(first("values"))
# ).show(truncate=0)

"""
Question:
You are given a DataFrame with a single row where each column contains a comma-separated
string. Each subsequent column contains all the values from the previous column plus one
additional value.

Input Table:
+-----+---------+------------+---------------+
| col1| col2    | col3       | col4          |
+-----+---------+------------+---------------+
| m1  | m1,m2   | m1,m2,m3   | m1,m2,m3,m4   |
+-----+---------+------------+---------------+

Write a PySpark program to transform the DataFrame into a single-column DataFrame by
stacking the values from each column into separate rows while preserving the column order.

Expected Output:
+---------------+
| col           |
+---------------+
| m1            |
| m1,m2         |
| m1,m2,m3      |
| m1,m2,m3,m4   |
+---------------+

The output should contain one row for each input column in the same left-to-right order.
"""

data = [
    ("m1", "m1,m2", "m1,m2,m3", "m1,m2,m3,m4")
]
columns = ["col1", "col2", "col3", "col4"]
df = spark.createDataFrame(data, columns)
df.show(truncate=False)

(
    df.withColumn(
        "COL",
        expr("""
            concat_ws('~',col1,col2,col3,col4)
        """)
    )
    .drop("col1","col2","col3","col4")
    .withColumn(
        "COL",
        expr("""
            explode_outer(split(COL,'~'))
        """)
    )
).show(truncate=0)







