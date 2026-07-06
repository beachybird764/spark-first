import os
from pyspark import SparkConf, SparkContext
from pyspark.sql import SparkSession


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



# SQL GET READY CODE

data = [
    (0, "06-26-2011", 300.4, "Exercise", "GymnasticsPro", "cash"),
    (1, "05-26-2011", 200.0, "Exercise Band", "Weightlifting", "credit"),
    (2, "06-01-2011", 300.4, "Exercise", "Gymnastics Pro", "cash"),
    (3, "06-05-2011", 100.0, "Gymnastics", "Rings", "credit"),
    (4, "12-17-2011", 300.0, "Team Sports", "Field", "cash"),
    (5, "02-14-2011", 200.0, "Gymnastics", None, "cash"),
    (6, "06-05-2011", 100.0, "Exercise", "Rings", "credit"),
    (7, "12-17-2011", 300.0, "Team Sports", "Field", "cash"),
    (8, "02-14-2011", 200.0, "Gymnastics", None, "cash")
]

df = spark.createDataFrame(
    data,
    ["id", "tdate", "amount", "category", "product", "spendby"]
)

df.show()

# +---+----------+------+-------------+--------------+-------+
# | id|     tdate|amount|     category|       product|spendby|
# +---+----------+------+-------------+--------------+-------+
# |  0|06-26-2011| 300.4|     Exercise| GymnasticsPro|   cash|
# |  1|05-26-2011| 200.0|Exercise Band| Weightlifting| credit|
# |  2|06-01-2011| 300.4|     Exercise|Gymnastics Pro|   cash|
# |  3|06-05-2011| 100.0|   Gymnastics|         Rings| credit|
# |  4|12-17-2011| 300.0|  Team Sports|         Field|   cash|
# |  5|02-14-2011| 200.0|   Gymnastics|          NULL|   cash|
# |  6|06-05-2011| 100.0|     Exercise|         Rings| credit|
# |  7|12-17-2011| 300.0|  Team Sports|         Field|   cash|
# |  8|02-14-2011| 200.0|   Gymnastics|          NULL|   cash|
# +---+----------+------+-------------+--------------+-------+

data2 = [
    (4, "12-17-2011", 300.0, "Team Sports", "Field", "cash"),
    (5, "02-14-2011", 200.0, "Gymnastics", None, "cash"),
    (6, "02-14-2011", 200.0, "Winter", None, "cash"),
    (7, "02-14-2011", 200.0, "Winter", None, "cash")
]

df1 = spark.createDataFrame(
    data2,
    ["id", "tdate", "amount", "category", "product", "spendby"]
)
df1.show()

# +---+----------+------+-----------+-------+-------+
# | id|     tdate|amount|   category|product|spendby|
# +---+----------+------+-----------+-------+-------+
# |  4|12-17-2011| 300.0|Team Sports|  Field|   cash|
# |  5|02-14-2011| 200.0| Gymnastics|   NULL|   cash|
# |  6|02-14-2011| 200.0|     Winter|   NULL|   cash|
# |  7|02-14-2011| 200.0|     Winter|   NULL|   cash|
# +---+----------+------+-----------+-------+-------+

data3 = [
    (1, "raj"),
    (2, "ravi"),
    (3, "sai"),
    (5, "rani")
]

cust = spark.createDataFrame(data3, ["id", "name"])
cust.show()

# +---+----+
# | id|name|
# +---+----+
# |  1| raj|
# |  2|ravi|
# |  3| sai|
# |  5|rani|
# +---+----+

data4 = [
    (1, "mouse"),
    (3, "mobile"),
    (7, "laptop")
]

prod = spark.createDataFrame(data4, ["id", "product"])
prod.show()

# +---+-------+
# | id|product|
# +---+-------+
# |  1|  mouse|
# |  3| mobile|
# |  7| laptop|
# +---+-------+

df.createOrReplaceTempView("table")
df1.createOrReplaceTempView("table1")
cust.createOrReplaceTempView("cust")
prod.createOrReplaceTempView("prod")

df.persist()
df1.persist()
cust.persist()
prod.persist()
# 🔴Don't touch the above code🔴

spark.sql("select * from table").show()

# +---+----------+------+-------------+--------------+-------+
# | id|     tdate|amount|     category|       product|spendby|
# +---+----------+------+-------------+--------------+-------+
# |  0|06-26-2011| 300.4|     Exercise| GymnasticsPro|   cash|
# |  1|05-26-2011| 200.0|Exercise Band| Weightlifting| credit|
# |  2|06-01-2011| 300.4|     Exercise|Gymnastics Pro|   cash|
# |  3|06-05-2011| 100.0|   Gymnastics|         Rings| credit|
# |  4|12-17-2011| 300.0|  Team Sports|         Field|   cash|
# |  5|02-14-2011| 200.0|   Gymnastics|          NULL|   cash|
# |  6|06-05-2011| 100.0|     Exercise|         Rings| credit|
# |  7|12-17-2011| 300.0|  Team Sports|         Field|   cash|
# |  8|02-14-2011| 200.0|   Gymnastics|          NULL|   cash|
# +---+----------+------+-------------+--------------+-------+

# select all records from table where category is exercise
spark.sql("select * "
          "from table "
          "where category = 'Exercise' ").show()

# +---+----------+------+--------+--------------+-------+
# | id|     tdate|amount|category|       product|spendby|
# +---+----------+------+--------+--------------+-------+
# |  0|06-26-2011| 300.4|Exercise| GymnasticsPro|   cash|
# |  2|06-01-2011| 300.4|Exercise|Gymnastics Pro|   cash|
# |  6|06-05-2011| 100.0|Exercise|         Rings| credit|
# +---+----------+------+--------+--------------+-------+

# select records id, tdate, category, spendby from table where category is exercise and spendby is cash
spark.sql("select id, tdate, category, spendby "
          "from table "
          "where category = 'Exercise' and spendby = 'cash'").show()

# +---+----------+--------+-------+
# | id|     tdate|category|spendby|
# +---+----------+--------+-------+
# |  0|06-26-2011|Exercise|   cash|
# |  2|06-01-2011|Exercise|   cash|
# +---+----------+--------+-------+

# find records where category is exercise as well as gymnastic from table
spark.sql("select * "
          "from table "
          "where category in ('Exercise','Gymnastics')").show()

# +---+----------+------+----------+--------------+-------+
# | id|     tdate|amount|  category|       product|spendby|
# +---+----------+------+----------+--------------+-------+
# |  0|06-26-2011| 300.4|  Exercise| GymnasticsPro|   cash|
# |  2|06-01-2011| 300.4|  Exercise|Gymnastics Pro|   cash|
# |  3|06-05-2011| 100.0|Gymnastics|         Rings| credit|
# |  5|02-14-2011| 200.0|Gymnastics|          NULL|   cash|
# |  6|06-05-2011| 100.0|  Exercise|         Rings| credit|
# |  8|02-14-2011| 200.0|Gymnastics|          NULL|   cash|
# +---+----------+------+----------+--------------+-------+

# category not equal to exercise and gymnastics
spark.sql("""
          select *
          from table
          where category not in ('Exercise', 'Gymnastic')
          """).show()

# +---+----------+------+-------------+-------------+-------+
# | id|     tdate|amount|     category|      product|spendby|
# +---+----------+------+-------------+-------------+-------+
# |  1|05-26-2011| 200.0|Exercise Band|Weightlifting| credit|
# |  3|06-05-2011| 100.0|   Gymnastics|        Rings| credit|
# |  4|12-17-2011| 300.0|  Team Sports|        Field|   cash|
# |  5|02-14-2011| 200.0|   Gymnastics|         NULL|   cash|
# |  7|12-17-2011| 300.0|  Team Sports|        Field|   cash|
# |  8|02-14-2011| 200.0|   Gymnastics|         NULL|   cash|
# +---+----------+------+-------------+-------------+-------+

# filter records where products contains gymnastics
spark.sql("select * "
          "from table "
          "where product like '%Gymnastics%'").show()

# +---+----------+------+--------+--------------+-------+
# | id|     tdate|amount|category|       product|spendby|
# +---+----------+------+--------+--------------+-------+
# |  0|06-26-2011| 300.4|Exercise| GymnasticsPro|   cash|
# |  2|06-01-2011| 300.4|Exercise|Gymnastics Pro|   cash|
# +---+----------+------+--------+--------------+-------+

# category not equal to exercise
spark.sql("""
      select *
      from table
      where category <> 'Exercise'
""").show()

# +---+----------+------+-------------+-------------+-------+
# | id|     tdate|amount|     category|      product|spendby|
# +---+----------+------+-------------+-------------+-------+
# |  1|05-26-2011| 200.0|Exercise Band|Weightlifting| credit|
# |  3|06-05-2011| 100.0|   Gymnastics|        Rings| credit|
# |  4|12-17-2011| 300.0|  Team Sports|        Field|   cash|
# |  5|02-14-2011| 200.0|   Gymnastics|         NULL|   cash|
# |  7|12-17-2011| 300.0|  Team Sports|        Field|   cash|
# |  8|02-14-2011| 200.0|   Gymnastics|         NULL|   cash|
# +---+----------+------+-------------+-------------+-------+

# find records where product is null
spark.sql("""
      select *
      from table
      where product is null
""").show()

# +---+----------+------+----------+-------+-------+
# | id|     tdate|amount|  category|product|spendby|
# +---+----------+------+----------+-------+-------+
# |  5|02-14-2011| 200.0|Gymnastics|   NULL|   cash|
# |  8|02-14-2011| 200.0|Gymnastics|   NULL|   cash|
# +---+----------+------+----------+-------+-------+

# find records where product is not null
spark.sql("""
      select *
      from table
      where product is not null
""").show()

# +---+----------+------+-------------+--------------+-------+
# | id|     tdate|amount|     category|       product|spendby|
# +---+----------+------+-------------+--------------+-------+
# |  0|06-26-2011| 300.4|     Exercise| GymnasticsPro|   cash|
# |  1|05-26-2011| 200.0|Exercise Band| Weightlifting| credit|
# |  2|06-01-2011| 300.4|     Exercise|Gymnastics Pro|   cash|
# |  3|06-05-2011| 100.0|   Gymnastics|         Rings| credit|
# |  4|12-17-2011| 300.0|  Team Sports|         Field|   cash|
# |  6|06-05-2011| 100.0|     Exercise|         Rings| credit|
# |  7|12-17-2011| 300.0|  Team Sports|         Field|   cash|
# +---+----------+------+-------------+--------------+-------+

# find max id and min id
spark.sql("""
    Select
        min(id) as minimum,
        max(id) as maximum
    from table
""").show()

# +-------+-------+
# |minimum|maximum|
# +-------+-------+
# |      0|      8|
# +-------+-------+

# count number  of records
spark.sql("""
    Select count(1) as record_count
    from table
""").show()

# +------------+
# |record_count|
# +------------+
# |           9|
# +------------+

# I need status column where cash = 1, credit = 0 otherwise -1
# by using conditional statement
spark.sql("""
    select *,
        case
            when spendby = 'cash' then 1
            when spendby = 'credit' then 0 else -1
        end as status
    from table
""").show()

# +---+----------+------+-------------+--------------+-------+------+
# | id|     tdate|amount|     category|       product|spendby|status|
# +---+----------+------+-------------+--------------+-------+------+
# |  0|06-26-2011| 300.4|     Exercise| GymnasticsPro|   cash|     1|
# |  1|05-26-2011| 200.0|Exercise Band| Weightlifting| credit|     0|
# |  2|06-01-2011| 300.4|     Exercise|Gymnastics Pro|   cash|     1|
# |  3|06-05-2011| 100.0|   Gymnastics|         Rings| credit|     0|
# |  4|12-17-2011| 300.0|  Team Sports|         Field|   cash|     1|
# |  5|02-14-2011| 200.0|   Gymnastics|          NULL|   cash|     1|
# |  6|06-05-2011| 100.0|     Exercise|         Rings| credit|     0|
# |  7|12-17-2011| 300.0|  Team Sports|         Field|   cash|     1|
# |  8|02-14-2011| 200.0|   Gymnastics|          NULL|   cash|     1|
# +---+----------+------+-------------+--------------+-------+------+

# concat id, amount, product column as concat_result
spark.sql("""
    Select
        id, product, amount,
        concat(id,'-',product,'-',amount) as concat_result,
        concat_ws('-',id,product,amount) as another_concat_result
    from table
""").show(truncate=False)

# +---+--------------+------+----------------------+----------------------+
# |id |product       |amount|concat_result         |another_concat_result |
# +---+--------------+------+----------------------+----------------------+
# |0  |GymnasticsPro |300.4 |0-GymnasticsPro-300.4 |0-GymnasticsPro-300.4 |
# |1  |Weightlifting |200.0 |1-Weightlifting-200.0 |1-Weightlifting-200.0 |
# |2  |Gymnastics Pro|300.4 |2-Gymnastics Pro-300.4|2-Gymnastics Pro-300.4|
# |3  |Rings         |100.0 |3-Rings-100.0         |3-Rings-100.0         |
# |4  |Field         |300.0 |4-Field-300.0         |4-Field-300.0         |
# |5  |NULL          |200.0 |NULL                  |5-200.0               |
# |6  |Rings         |100.0 |6-Rings-100.0         |6-Rings-100.0         |
# |7  |Field         |300.0 |7-Field-300.0         |7-Field-300.0         |
# |8  |NULL          |200.0 |NULL                  |8-200.0               |
# +---+--------------+------+----------------------+----------------------+

# making the string all upper case or lower case
spark.sql("""
    select category,
        upper(category) as uppers,
        lower(category) as lowers
        from table
""").show()

# +-------------+-------------+-------------+
# |     category|       uppers|       lowers|
# +-------------+-------------+-------------+
# |     Exercise|     EXERCISE|     exercise|
# |Exercise Band|EXERCISE BAND|exercise band|
# |     Exercise|     EXERCISE|     exercise|
# |   Gymnastics|   GYMNASTICS|   gymnastics|
# |  Team Sports|  TEAM SPORTS|  team sports|
# |   Gymnastics|   GYMNASTICS|   gymnastics|
# |     Exercise|     EXERCISE|     exercise|
# |  Team Sports|  TEAM SPORTS|  team sports|
# |   Gymnastics|   GYMNASTICS|   gymnastics|
# +-------------+-------------+-------------+

# finding ceil and floor of the amount
# ceil():  just immediate next integer
# round(): give the nearest integer value
# floor(): just immediate previous integer
spark.sql("""
    select
        amount,
        ceil(amount)  as CEIL_AMOUNT,
        floor(amount) as FLOOR_AMOUNT,
        round(amount) as ROUND_AMOUNT
    from table
""").show()

# +------+-----------+------------+------------+
# |amount|CEIL_AMOUNT|FLOOR_AMOUNT|ROUND_AMOUNT|
# +------+-----------+------------+------------+
# | 300.4|        301|         300|       300.0|
# | 200.0|        200|         200|       200.0|
# | 300.4|        301|         300|       300.0|
# | 100.0|        100|         100|       100.0|
# | 300.0|        300|         300|       300.0|
# | 200.0|        200|         200|       200.0|
# | 100.0|        100|         100|       100.0|
# | 300.0|        300|         300|       300.0|
# | 200.0|        200|         200|       200.0|
# +------+-----------+------------+------------+

# Coalesce(): this will help you to replace null records from any fields
spark.sql("""
    select product,
        coalesce(product,'NA') as null_replaced_product
    from table
""").show()

# +--------------+---------------------+
# |       product|null_replaced_product|
# +--------------+---------------------+
# | GymnasticsPro|        GymnasticsPro|
# | Weightlifting|        Weightlifting|
# |Gymnastics Pro|       Gymnastics Pro|
# |         Rings|                Rings|
# |         Field|                Field|
# |          NULL|                   NA|
# |         Rings|                Rings|
# |         Field|                Field|
# |          NULL|                   NA|
# +--------------+---------------------+

# Trim(): help with removing spaces from beginning and ends of the string
spark.sql("""
    select product,
        trim(product) as Trimmed_product
    from table
""").show()

# +--------------+---------------+
# |       product|Trimmed_product|
# +--------------+---------------+
# | GymnasticsPro|  GymnasticsPro|
# | Weightlifting|  Weightlifting|
# |Gymnastics Pro| Gymnastics Pro|
# |         Rings|          Rings|
# |         Field|          Field|
# |          NULL|           NULL|
# |         Rings|          Rings|
# |         Field|          Field|
# |          NULL|           NULL|
# +--------------+---------------+

# substring(<column_name>, <give_index_from_where>, <number_of_characters_want_to_split>)
# substring_index(<column_name>, '<delimiter>', <count>)
# split(<column_name>, '<delimiter>')[index_num_which_you_want]
# get(<array>, index_num_which_you_want)
# example: get(split(product, ' '), 1)  => this will not through any null exceptions
spark.sql("""
    select product,
        substring(product, 1, 6) as six_split_char_from_index_1,
        substring(product, 3, 6) as six_split_char_from_index_3,
        substring_index(product, ' ', 1) as substring_index_1,
        substring_index(product, ' ', 2) as substring_index_2,
        split(product, ' ')[0] as first_split_char,
      --  split(product, ' ')[1] as Second_split_char, -- will through nullException
        get(split(product, ' '), 1) as Second_split_char_with_get
    from table
""").show()

# +--------------+---------------------------+---------------------------+-----------------+-----------------+----------------+--------------------------+
# |       product|six_split_char_from_index_1|six_split_char_from_index_3|substring_index_1|substring_index_2|first_split_char|Second_split_char_with_get|
# +--------------+---------------------------+---------------------------+-----------------+-----------------+----------------+--------------------------+
# | GymnasticsPro|                     Gymnas|                     mnasti|    GymnasticsPro|    GymnasticsPro|   GymnasticsPro|                      NULL|
# | Weightlifting|                     Weight|                     ightli|    Weightlifting|    Weightlifting|   Weightlifting|                      NULL|
# |Gymnastics Pro|                     Gymnas|                     mnasti|       Gymnastics|   Gymnastics Pro|      Gymnastics|                       Pro|
# |         Rings|                      Rings|                        ngs|            Rings|            Rings|           Rings|                      NULL|
# |         Field|                      Field|                        eld|            Field|            Field|           Field|                      NULL|
# |          NULL|                       NULL|                       NULL|             NULL|             NULL|            NULL|                      NULL|
# |         Rings|                      Rings|                        ngs|            Rings|            Rings|           Rings|                      NULL|
# |         Field|                      Field|                        eld|            Field|            Field|           Field|                      NULL|
# |          NULL|                       NULL|                       NULL|             NULL|             NULL|            NULL|                      NULL|
# +--------------+---------------------------+---------------------------+-----------------+-----------------+----------------+--------------------------+

# union all : just merge two tables as it is
# union     : it merges two tables + remove the duplicate records as well
spark.sql("""
    select * from table

    union

    select * from table1
""").show()

# +---+----------+------+-------------+--------------+-------+
# | id|     tdate|amount|     category|       product|spendby|
# +---+----------+------+-------------+--------------+-------+
# |  7|12-17-2011| 300.0|  Team Sports|         Field|   cash|
# |  0|06-26-2011| 300.4|     Exercise| GymnasticsPro|   cash|
# |  6|06-05-2011| 100.0|     Exercise|         Rings| credit|
# |  3|06-05-2011| 100.0|   Gymnastics|         Rings| credit|
# |  2|06-01-2011| 300.4|     Exercise|Gymnastics Pro|   cash|
# |  4|12-17-2011| 300.0|  Team Sports|         Field|   cash|
# |  1|05-26-2011| 200.0|Exercise Band| Weightlifting| credit|
# |  8|02-14-2011| 200.0|   Gymnastics|          NULL|   cash|
# |  5|02-14-2011| 200.0|   Gymnastics|          NULL|   cash|
# |  6|02-14-2011| 200.0|       Winter|          NULL|   cash|
# |  7|02-14-2011| 200.0|       Winter|          NULL|   cash|
# +---+----------+------+-------------+--------------+-------+

spark.sql("""
    select * from table

    union all

    select * from table1
""").show()

# +---+----------+------+-------------+--------------+-------+
# | id|     tdate|amount|     category|       product|spendby|
# +---+----------+------+-------------+--------------+-------+
# |  0|06-26-2011| 300.4|     Exercise| GymnasticsPro|   cash|
# |  1|05-26-2011| 200.0|Exercise Band| Weightlifting| credit|
# |  2|06-01-2011| 300.4|     Exercise|Gymnastics Pro|   cash|
# |  3|06-05-2011| 100.0|   Gymnastics|         Rings| credit|
# |  4|12-17-2011| 300.0|  Team Sports|         Field|   cash|
# |  5|02-14-2011| 200.0|   Gymnastics|          NULL|   cash|
# |  6|06-05-2011| 100.0|     Exercise|         Rings| credit|
# |  7|12-17-2011| 300.0|  Team Sports|         Field|   cash|
# |  8|02-14-2011| 200.0|   Gymnastics|          NULL|   cash|
# |  4|12-17-2011| 300.0|  Team Sports|         Field|   cash|
# |  5|02-14-2011| 200.0|   Gymnastics|          NULL|   cash|
# |  6|02-14-2011| 200.0|       Winter|          NULL|   cash|
# |  7|02-14-2011| 200.0|       Winter|          NULL|   cash|
# +---+----------+------+-------------+--------------+-------+

# aggregation
spark.sql("""
    select
        category,
        sum(amount)          as amount_sum_category_wise,
        round(avg(amount),2) as amount_avg_category_wise,
        max(amount)          as max_category_wise,
        min(amount)          as min_category_wise
    from table
        group by category
""").show()

# +-------------+------------------------+------------------------+-----------------+-----------------+
# |     category|amount_sum_category_wise|amount_avg_category_wise|max_category_wise|min_category_wise|
# +-------------+------------------------+------------------------+-----------------+-----------------+
# |   Gymnastics|                   500.0|                  166.67|            200.0|            100.0|
# |  Team Sports|                   600.0|                   300.0|            300.0|            300.0|
# |     Exercise|                   700.8|                   233.6|            300.4|            100.0|
# |Exercise Band|                   200.0|                   200.0|            200.0|            200.0|
# +-------------+------------------------+------------------------+-----------------+-----------------+

# aggregation with multiple group by
spark.sql("""
    select
        category, spendby,
        sum(amount) as amount_sum_category_wise,
        avg(amount) as amount_avg_category_wise,
        max(amount) as max_category_wise,
        min(amount) as min_category_wise
    from table
        group by category, spendby
""").show()

# +-------------+-------+------------------------+------------------------+-----------------+-----------------+
# |     category|spendby|amount_sum_category_wise|amount_avg_category_wise|max_category_wise|min_category_wise|
# +-------------+-------+------------------------+------------------------+-----------------+-----------------+
# |   Gymnastics|   cash|                   400.0|                   200.0|            200.0|            200.0|
# |     Exercise|   cash|                   600.8|                   300.4|            300.4|            300.4|
# |     Exercise| credit|                   100.0|                   100.0|            100.0|            100.0|
# |  Team Sports|   cash|                   600.0|                   300.0|            300.0|            300.0|
# |Exercise Band| credit|                   200.0|                   200.0|            200.0|            200.0|
# |   Gymnastics| credit|                   100.0|                   100.0|            100.0|            100.0|
# +-------------+-------+------------------------+------------------------+-----------------+-----------------+

# aggregation and order by
spark.sql("""
    select
        category,
        sum(amount) as amount_sum_category_wise
    from table
        group by category
        order by amount_sum_category_wise desc
""").show()

# +-------------+------------------------+
# |     category|amount_sum_category_wise|
# +-------------+------------------------+
# |     Exercise|                   700.8|
# |  Team Sports|                   600.0|
# |   Gymnastics|                   500.0|
# |Exercise Band|                   200.0|
# +-------------+------------------------+

# group by with having
spark.sql("""
      select category, count(1)
      from table
      group by category
      having count(1) > 1
""").show()

# +-----------+--------+
# |   category|count(1)|
# +-----------+--------+
# | Gymnastics|       3|
# |Team Sports|       2|
# |   Exercise|       3|
# +-----------+--------+


# window functions
# row_number()
# rank()
# dense_rank()
# lead()
# lag()
# max()
# min()

spark.sql("""
    select category, amount, id,
        row_number() over (
            partition by category
            order by amount desc
        ) as row_window
    from table
""").show()

# +-------------+------+---+----------+
# |     category|amount| id|row_window|
# +-------------+------+---+----------+
# |     Exercise| 300.4|  0|         1|
# |     Exercise| 300.4|  2|         2|
# |     Exercise| 100.0|  6|         3|
# |Exercise Band| 200.0|  1|         1|
# |   Gymnastics| 200.0|  5|         1|
# |   Gymnastics| 200.0|  8|         2|
# |   Gymnastics| 100.0|  3|         3|
# |  Team Sports| 300.0|  4|         1|
# |  Team Sports| 300.0|  7|         2|
# +-------------+------+---+----------+

spark.sql("""
    select category, amount, id,
        rank() over (
            partition by category
            order by amount desc
        ) as rank_window
    from table
""").show()

# +-------------+------+---+-----------+
# |     category|amount| id|rank_window|
# +-------------+------+---+-----------+
# |     Exercise| 300.4|  0|          1|
# |     Exercise| 300.4|  2|          1|
# |     Exercise| 100.0|  6|          3|
# |Exercise Band| 200.0|  1|          1|
# |   Gymnastics| 200.0|  5|          1|
# |   Gymnastics| 200.0|  8|          1|
# |   Gymnastics| 100.0|  3|          3|
# |  Team Sports| 300.0|  4|          1|
# |  Team Sports| 300.0|  7|          1|
# +-------------+------+---+-----------+

spark.sql("""
    select category, amount, id,
        dense_rank() over (
            partition by category
            order by amount desc
        ) as dense_rank_window
    from table
""").show()

# +-------------+------+---+-----------------+
# |     category|amount| id|dense_rank_window|
# +-------------+------+---+-----------------+
# |     Exercise| 300.4|  0|                1|
# |     Exercise| 300.4|  2|                1|
# |     Exercise| 100.0|  6|                2|
# |Exercise Band| 200.0|  1|                1|
# |   Gymnastics| 200.0|  5|                1|
# |   Gymnastics| 200.0|  8|                1|
# |   Gymnastics| 100.0|  3|                2|
# |  Team Sports| 300.0|  4|                1|
# |  Team Sports| 300.0|  7|                1|
# +-------------+------+---+-----------------+

spark.sql("""
    select category, amount,
        lag(amount) over (partition by category order by amount desc) as prev_amt
        from table
""").show()

# +-------------+------+--------+
# |     category|amount|prev_amt|
# +-------------+------+--------+
# |     Exercise| 300.4|    NULL|
# |     Exercise| 300.4|   300.4|
# |     Exercise| 100.0|   300.4|
# |Exercise Band| 200.0|    NULL|
# |   Gymnastics| 200.0|    NULL|
# |   Gymnastics| 200.0|   200.0|
# |   Gymnastics| 100.0|   200.0|
# |  Team Sports| 300.0|    NULL|
# |  Team Sports| 300.0|   300.0|
# +-------------+------+--------+

spark.sql("""
    select category, amount,
        lead(amount) over (partition by category order by amount desc) as nxt_amt
        from table
""").show()

# +-------------+------+-------+
# |     category|amount|nxt_amt|
# +-------------+------+-------+
# |     Exercise| 300.4|  300.4|
# |     Exercise| 300.4|  100.0|
# |     Exercise| 100.0|   NULL|
# |Exercise Band| 200.0|   NULL|
# |   Gymnastics| 200.0|  200.0|
# |   Gymnastics| 200.0|  100.0|
# |   Gymnastics| 100.0|   NULL|
# |  Team Sports| 300.0|  300.0|
# |  Team Sports| 300.0|   NULL|
# +-------------+------+-------+

spark.sql("""
    select category,
        max(amount) over (partition by category) as max_in_category
        from table
""").show()

# +-------------+---------------+
# |     category|max_in_category|
# +-------------+---------------+
# |     Exercise|          300.4|
# |     Exercise|          300.4|
# |     Exercise|          300.4|
# |Exercise Band|          200.0|
# |   Gymnastics|          200.0|
# |   Gymnastics|          200.0|
# |   Gymnastics|          200.0|
# |  Team Sports|          300.0|
# |  Team Sports|          300.0|
# +-------------+---------------+

spark.sql("""
    select category,
        min(amount) over (partition by category) as min_in_category
        from table
""").show()

# +-------------+---------------+
# |     category|min_in_category|
# +-------------+---------------+
# |     Exercise|          100.0|
# |     Exercise|          100.0|
# |     Exercise|          100.0|
# |Exercise Band|          200.0|
# |   Gymnastics|          100.0|
# |   Gymnastics|          100.0|
# |   Gymnastics|          100.0|
# |  Team Sports|          300.0|
# |  Team Sports|          300.0|
# +-------------+---------------+


# all types of Joins
spark.sql("""
    select
        c.id,
        c.name,
        p.product
    from cust c
    inner join prod p
    on c.id = p.id
""").show()

# +---+----+-------+
# | id|name|product|
# +---+----+-------+
# |  1| raj|  mouse|
# |  3| sai| mobile|
# +---+----+-------+

spark.sql("""
    select
        c.id,
        c.name,
        p.product
    from cust c
    left join prod p
    on c.id = p.id
""").show()

# +---+----+-------+
# | id|name|product|
# +---+----+-------+
# |  1| raj|  mouse|
# |  2|ravi|   NULL|
# |  3| sai| mobile|
# |  5|rani|   NULL|
# +---+----+-------+

spark.sql("""
    select
        p.id,
        c.name,
        p.product
    from cust c
    right join prod p
    on c.id = p.id
""").show()

# +---+----+-------+
# | id|name|product|
# +---+----+-------+
# |  1| raj|  mouse|
# |  3| sai| mobile|
# |  7|NULL| laptop|
# +---+----+-------+

spark.sql("""
    select *
    from cust c
    full outer join prod p 
    on c.id = p.id
""").show()

# +----+----+----+-------+
# |  id|name|  id|product|
# +----+----+----+-------+
# |   1| raj|   1|  mouse|
# |   2|ravi|NULL|   NULL|
# |   3| sai|   3| mobile|
# |   5|rani|NULL|   NULL|
# |NULL|NULL|   7| laptop|
# +----+----+----+-------+

spark.sql("""
    select *
    from cust c
    cross join prod p
""").show()

# +---+----+---+-------+
# | id|name| id|product|
# +---+----+---+-------+
# |  1| raj|  1|  mouse|
# |  1| raj|  3| mobile|
# |  1| raj|  7| laptop|
# |  2|ravi|  1|  mouse|
# |  2|ravi|  3| mobile|
# |  2|ravi|  7| laptop|
# |  3| sai|  1|  mouse|
# |  3| sai|  3| mobile|
# |  3| sai|  7| laptop|
# |  5|rani|  1|  mouse|
# |  5|rani|  3| mobile|
# |  5|rani|  7| laptop|
# +---+----+---+-------+


df.unpersist()
df1.unpersist()
cust.unpersist()
prod.unpersist()

sc.stop()
spark.stop()




























