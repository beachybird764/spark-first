import os
from pyspark import SparkConf, SparkContext
from pyspark.examples.src.main import python
from pyspark.sql import SparkSession
from pyspark.sql.functions import *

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
sparkContext = SparkContext(conf=conf)
spark = (
    SparkSession.builder
    .appName("spark-session")
    .master("local[*]")
    .getOrCreate()
)

# 🔴Don't touch the above code🔴


##### Creating a dataframe form .txt file #####
df = (
    spark.read
    .format("csv")
    .option("header", "False")
    .option("inferSchema", "True")
    .load("dt.txt")
    .toDF("txnid", "txndate", "amount", "category", "product", "mode")
)
# df.show(truncate=0)
df.createOrReplaceTempView('table')

############################ DSL ############################

# df.select("txnid", "txndate", "category").show()
#
# df.drop("txndate", "category").show()

# df.filter("""
#     category = 'Exercise'
# """).show()
#
# df.filter("""
#     category = 'Exercise' and mode = 'cash'
# """).show()
#
# df.filter("""
#     category = 'Exercise' or  mode = 'cash'
# """).show()
#
# df.filter("""
#     category in ('Exercise' , 'Gymnastics')
# """).show()

# df.filter("""
#     product like '%Gymnastics%'
# """).show()
#
# df.filter("""
#     product is null
# """).show()
#
# df.filter("""
#     product is not null
# """).show()
#
# df.filter("""
#     category <> 'Exercise'
# """).show()

# df.selectExpr(
#     "txnid",
#     "txndate",
#     "amount",
#     "upper(category) as CATEGORY" ,
#     "product",
#     "mode"
# ).show()
#
# df.selectExpr(
#     "txnid",                              # select operation
#     "txndate",                            # select operation
#     "cast(amount+100 as int) as amount",  # Expression
#     "upper(category) as CATEGORY" ,       # Expression
#     "concat(product,'~zeyo')",            # Expression
#     "mode"                                # select operation
# ).show()

# # Show only 2011 in a separate column
# df.selectExpr("split(txndate,'-')[2] as year").show()
#
# # if cash then 0 and if credit then 1
# df.selectExpr("""
#     case
#         when mode = 'cash' then 0
#         when mode = 'credit' then 1
#         else 2
#     end as status
# """).show()

# df.printSchema()



# df.withColumn("category" , expr("upper(category)")).show()

# (
#     df.withColumn("category" , expr("upper(category)"))
#     .withColumn("amount", expr("cast(amount + 100 as int)"))
#     .withColumn("txndata", expr("split(txndate, '-')[2]"))
#     .withColumn("txndate", expr("split(txndate, '-')[2]"))
#     .withColumn("status", expr("""
#         case
#             when mode = 'cash'   then 0
#             when mode = 'credit' then 1
#             else 2
#         end
#     """))
#     .withColumnRenamed("txndate","year")
#     .withColumn("timestamp", current_timestamp())
#     .withColumn("rowNumber", monotonically_increasing_id())
# ).orderBy("amount") \
#     .show(truncate=0)
#     # .orderBy(col("amt").desc()) \

# df.select("mode").distinct().show()

#
# data1 = [
#     (1, "raj"),
#     (2, "ravi"),
#     (3, "sai"),
#     (5, "rani")
# ]
#
# cust = spark.createDataFrame(data1, ["id", "name"])
# # cust.show()
#
# data2 = [
#     (1, "mouse"),
#     (3, "mobile"),
#     (7, "laptop")
# ]
#
# prod = spark.createDataFrame(data2, ["id", "product"])
# # prod.show()
#
# cust.createOrReplaceTempView("cust")
# prod.createOrReplaceTempView("prod")

# # Using SparkSQL
# spark.sql("""
#     select
#         c.id,
#         c.name,
#         p.product
#     from cust c
#     inner join prod p
#         on c.id = p.id
# """).show()


# Correct join types supported by PySpark
# "inner"
# "left"           # or "left_outer", "leftouter"
# "right"          # or "right_outer", "rightouter"
# "full"           # or "full_outer", "fullouter", "outer"
# "leftsemi"       # or "semi"
# "leftanti"       # or "anti"
# "cross"

# # using Spark DSL
# cust.join(prod, ["id"],'inner').show()  # Inner Join
# cust.join(prod, ["id"],'left').show() # Left Join
# cust.join(prod, ["id"],'Right').show() # Right Join
# cust.join(prod, ["id"],'full').show() # Full Join
# cust.join(prod, ["id"],'leftanti').show() # anti-left Join
# cust.crossJoin(prod).show() # cross Join


# data3 = [
#     (1, "mouse"),
#     (3, "mobile"),
#     (7, "laptop")
# ]
#
# prod1 = spark.createDataFrame(data3, ["custid", "product"])
# # prod1.show()
#
# cust.createOrReplaceTempView("prod1")

# cust.join(prod1, cust["id"] == prod1["custid"],'inner').drop("custid").show()  # Inner Join
# cust.join(prod1, cust["id"] == prod1["custid"],'left').drop("custid").show() # Left Join
# cust.join(prod1, cust["id"] == prod1["custid"],'Right').drop("custid").show() # Right Join
# cust.join(prod1, cust["id"] == prod1["custid"],'full').show() # Full Join
# cust.join(prod1, cust["id"] == prod1["custid"],'leftanti').drop("custid").show() # anti-left Join
#
#
# # in full join, I need only id column, but if any id is null,
# # then replace that with custid value. finally drop that custid
#
# # coalesce(id,custid) : Hey Check id column. If any nulls
# # replace them with value in the custid column
# cust.join(prod1, cust['id'] == prod1['custid'], 'full') \
#     .withColumn("id", expr("coalesce(id,custid)")) \
#     .show()
#
# # other way is case when condition
# cust.join(prod1, cust['id'] == prod1['custid'], 'full') \
#     .withColumn("id", expr("""
#         case
#             when id is null then custid else id
#         end
#     """)) \
#     .show()

#
# # scenario #1
# # input 1
# # | id | name |
# # | -- | ---- |
# # | 1  | A    |
# # | 2  | B    |
# # | 3  | C    |
# # | 4  | D    |
# #
# # input 2
# # | id | name1 |
# # | -- | ----- |
# # | 1  | A     |
# # | 2  | B     |
# # | 4  | X     |
# # | 5  | F     |
# #
# # expected output
# # | id | comment       |
# # | -- | ------------- |
# # | 3  | New in Source |
# # | 4  | mismatch      |
# # | 5  | New in Target |
#
# input11 = [
#     (1, "A"),
#     (2, "B"),
#     (3, "C"),
#     (4, "D")
# ]
# input22 = [
#     (1, "A"),
#     (2, "B"),
#     (4, "x"),
#     (5, "F")
# ]
#
# input1 = spark.createDataFrame(input11, ["id", "name"])
# input2 = spark.createDataFrame(input22, ["id", "name"])
# # input1.show()
# # input2.show()
#
# input1.createOrReplaceTempView("input1")
# input2.createOrReplaceTempView("input2")
#
# spark.sql("""
#     select * from input1
# """).show()
#
# spark.sql("""
#     select * from input2
# """).show()
#
#
#
# spark.sql("""
#     select
#         coalesce(source,target) as id,
#         case
#             when source_name <> target_name  then 'mismatch'
#             when source is null              then 'New in Source'
#             when target is null              then 'New in Target'
#         end as comment
#     from (
#         select
#             I1.id as source,
#             I1.name as source_name,
#             I2.id as target,
#             I2.name as target_name
#         from input1 I1
#         full outer join input2 I2
#         on I1.id = I2.id
#     )
#     where source is null
#        or target is null
#        or source_name <> target_name
#
# """).show()
#
# # writing it in dsl
# results = (
#     input1.alias('s').join(input2.alias('t'), ['id'], 'full')
#      .selectExpr(
#         "coalesce(s.id,t.id) as id",
#         """
#             case
#                 when s.name <> t.name then 'mismatch'
#                 when s.id is null then 'New in Target'
#                 when t.id is null then 'New in Source'
#             end as comment
#         """
#     )
#     .filter("comment is not null")
# )
# results.show()

# Lets practice aggregation
data5 = [
    ("Alice", "Google", 1200),
    ("Bob", "Microsoft", 1500),
    ("Frank", "Amazon", 1800),
    ("Alice", "Google", 1200),
    ("Grace", "Apple", 2100),
    ("Alice", "Google", 1700),
    ("Frank", "Amazon", 2500),
    ("Grace", "Microsoft", 1600),
    ("Bob", "Microsoft", 1500),
    ("Alice", "Netflix", 2200),
    ("Bob", "Apple", 1900),
    ("Grace", "Google", 1300),
    ("Kate", "Amazon", 2400),
    ("Alice", "Netflix", 2000),
    ("Frank", "Apple", 1750),
    ("Frank", "Microsoft", 1650),
    ("Grace", "Google", 1550),
    ("Grace", "Amazon", 2600),
    ("Bob", "Netflix", 2100),
    ("Alice", "Apple", 1950),
    ("Alice", "Google", 1200),
    ("Frank", "Amazon", 2500),
    ("Grace", "Microsoft", 1600),
]

aggDf = spark.createDataFrame(data5,["name", "company", "sale"])

# aggDf.groupBy("company").agg(
#     sum("sale").alias("total_sales"),
#     count("sale").alias("total_sales"),
#     collect_list("sale").alias("Sales_list"),
#     collect_set("sale").alias("Sales_list_unique")
# ).show(truncate=0)

# aggDf.groupBy("name","company").agg(
#     sum("sale").alias("total_sales_per_company"),
#     count("sale").alias("total_sales_count_per_company"),
#     collect_list("sale").alias("Sales_list_per_company"),
#     collect_set("sale").alias("Sales_list_unique_per_company")
# ).orderBy(col('name').asc()).show(truncate=0)

# scenario #4
data6 = [
    (1, "Mark Ray", "AB"),
    (2, "Peter Smith", "CD"),
    (1, "Mark Ray", "EF"),
    (2, "Peter Smith", "GH"),
    (2, "Peter Smith", "CD"),
    (3, "Kate", "IJ")
]

# Create DataFrame
aggDf1 = spark.createDataFrame(data6,["custid", "custname", "address"])
aggDf1.createOrReplaceTempView("aggDf1")

# aggDf1.groupBy("custid","custname").agg(
#     collect_set("address").alias("address_list")
# ).orderBy("custid").show(truncate=0)
#
# spark.sql("""
#     select
#         custid,
#         custname,
#         collect_set(address) as address_list
#     from aggDf1
#         group by custid, custname
#         order by custid
# """).show()

# scenario #21
data7 = [
    ("SEA", "SF", 300),
    ("CHI", "SEA", 2000),
    ("SF", "SEA", 300),
    ("SEA", "CHI", 2000),
    ("SEA", "LND", 500),
    ("LND", "SEA", 500),
    ("LND", "CHI", 1000),
    ("CHI", "NDL", 180)
]

# Create DataFrame
roundTripDf = spark.createDataFrame(data7,["from1", "to1", "dist1"])
roundTripDf.createOrReplaceTempView("roundTripDf")

t1 = roundTripDf.alias("t1")
t2 = roundTripDf.withColumnRenamed("from1", "from2") \
    .withColumnRenamed("to1", "to2") \
    .withColumnRenamed("dist1","dist2").alias("t2")

result = (
    (
        t1.join(
            t2,
            (col("t1.from1") == col("t2.to2")) &
            (col("t1.to1") == col("t2.from2")),
        "inner"
        )
        .filter("t1.from1 < t1.to1") # Optional: remove duplicates (e.g., SEA-SF and SF-SEA)
    ).selectExpr(
        "t1.from1",
        "t1.to1",
        "t1.dist1 + t2.dist2 as round_trip_dist"
    ).orderBy(col("t1.from1").desc())
)

result.show()

spark.sql("""
    with table1 as (
       select to1 as f, from1 as t,  dist1 as d
       from roundTripDf
    )
    select
        a.f,
        a.t,
        a.d + b.dist1 as final_dist
    from table1 a
    inner join roundTripDf b
    on a.f = b.from1 and a.t = b.to1
    where a.f < a.t
""").show()

spark.sql("""
    select
        a.from1,
        a.to1,
        a.dist1 + b.dist1 as roundTripDist
    from roundTripDf a
    join roundTripDf b
    on a.from1 = b.to1 and a.to1 = b.from1
        where a.from1 < a.to1
""").show()

# Nth highest salary deptwise
# n = 2
#
# result = (df
#           .withColumn(
#     "rn",
#     expr("""
#         row_number() over(
#             partition by dept
#             order by salary desc, id asc
#         )
#         """)
# )
#           .filter(expr(f"rn = {n}"))
#           .drop("rn")
#           )
#3
# result.show()




# df.show(truncate=0)
# aggDf.show(5,truncate=False)
# aggDf1.show(truncate=False)
roundTripDf.show(truncate=False)




