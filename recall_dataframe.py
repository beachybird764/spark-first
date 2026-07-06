import os
import urllib.request
from pyspark import SparkConf, SparkContext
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
        .setAppName("recall_dataframe")
        .setMaster("local[*]")
        .set("spark.driver.host", "localhost")
        .set("spark.default.parallelism","1")
)
sc = SparkContext(conf=conf)
spark = (
    SparkSession.builder
    .appName("recall_dataframe")
    .master("local[*]")
    .getOrCreate()
)

# 🔴Don't touch the above code🔴

print()
print("================== Read txt as CSV ==================")
print()
txtDf = (
    spark.read.format("csv")
    .option("header", "False")
    .option("inferSchema", "true")
    .load("dt.txt")
)

# new_columns = ['id','tdate','amount','category','product','mode']
# txtDf = txtDf.toDF(*new_columns)

# OR

txtDf = txtDf.toDF('id','tdate','amount','category','product','mode')
# print(txtDf.columns)
# txtDf.show(20,truncate=False)
# txtDf.printSchema()
# print(txtDf.count())


print()
print("================== Read CSV ==================")
print()
csvDf = (
    spark.read.format("csv")
    .option("header", "True")
    .option("inferSchema", "true")
    .load("usdata.csv")
)

# csvDf.show(20,truncate=False)
# csvDf.printSchema()
# print(csvDf.count())

print()
print("================== Read JSON ==================")
print()
jsonDf = (
    spark.read.format("json")
    .option("inferSchema", "true")
    .option("multiline","True")
    .load("file4.json")
)

# jsonDf.printSchema()
# jsonDf.show(20,truncate=False)
# jsonDf.printSchema()
# print(jsonDf.count())

print()
print("================== Read Parquet ==================")
print()
parquetDf = (
    spark.read.format("parquet")
    .option("inferSchema", "True")
    .load("file5.parquet")
)

# parquetDf.show(20,truncate=False)
# parquetDf.printSchema()
# print(parquetDf.count())

print()
print("================== Read orc ==================")
print()
orcDf = (
    spark.read.format("orc")
    .option("inferSchema", "True")
    .load("data.orc")
)

# orcDf.show(20,truncate=False)
# orcDf.printSchema()
# print(orcDf.count())


# Let's work upon the Nested JSON DF
print()
print("================== Read Nested JSON ==================")
nestedJsonDf = (
    spark.read.format("json")
    .option("multiline","true")
    .load("sampledata.json")
)

# nestedJsonDf.printSchema()

# Let's flatten this nestedJsonDf
print()
print("================== Flattening Nested JSON without explode ==================")
print()

nestedJsonDf = nestedJsonDf.selectExpr(
        "bio",
        "certifications",
        "contact.address.city",
        "contact.address.state",
        "contact.address.street",
        "contact.address.zipCode",
        "contact.email",
        "contact.phone",
        "designation",
        "education.courses",
        "education.degree",
        "education.graduationYear",
        "education.university",
        "employeeId",
        "employmentHistory",
        "name.firstName",
        "name.lastName",
        "preferences.languages",
        "preferences.notifications.email",
        "preferences.notifications.push",
        "preferences.notifications.sms",
        "preferences.workMode",
        "projects",
        "skills"
)

# nestedJsonDf.printSchema()


# now let's explode those all the arrays
print()
print("================== let's explode those all the arrays ==================")
print()
nestedJsonDf = (
    nestedJsonDf
    .withColumn("certifications",expr("explode_outer(certifications)"))
    .withColumn("courses",expr("explode_outer(courses)"))
    .withColumn("employmentHistory",expr("explode_outer(employmentHistory)"))
    .withColumn("languages",expr("explode_outer(languages)"))
    .withColumn("projects",expr("explode_outer(projects)"))
    .withColumn("skills",expr("explode_outer(skills)"))
)

# nestedJsonDf.printSchema()

# now let's flatten it completely
print()
print("================== let's flatten it completely ==================")
print()
nestedJsonDf = (
    nestedJsonDf
    .withColumn("certification_name",expr("certifications.name"))
    .withColumn("certification_year",expr("certifications.year"))
    .withColumn("company",expr("employmentHistory.company"))
    .withColumn("duration_end",expr("employmentHistory.duration.end"))
    .withColumn("duration_start",expr("employmentHistory.duration.start"))
    .withColumn("responsibilities",expr("explode_outer(employmentHistory.responsibilities)"))
    .withColumn("projectId",expr("projects.projectId"))
    .withColumn("projectName",expr("projects.projectName"))
    .withColumn("project_description",expr("projects.description"))
    .withColumn("project_technologies",expr("explode_outer(projects.technologies)"))
    .drop("certifications","employmentHistory","projects")
)

# nestedJsonDf.printSchema()
print()
print("================== Here the data is flattened ==================")
print()


url = "https://randomuser.me/api/0.8/?results=10"
with urllib.request.urlopen(url) as response:
    jsonurldata = response.read().decode('utf-8')
# print(jsonurldata)

json_rdd = sc.parallelize([jsonurldata])
webApiDf = spark.read.json(json_rdd)

# webApiDf.show()
# webApiDf.printSchema()

### Lets flatten the API data
final_df = (
    webApiDf.withColumn("results", expr("explode_outer(results)"))
    .withColumn("cell", expr("results.user.cell"))
    .withColumn("dob", expr("results.user.dob"))
    .withColumn("email", expr("results.user.email"))
    .withColumn("gender", expr("results.user.gender"))
    .withColumn("city", expr("results.user.location.city"))
    .withColumn("state", expr("results.user.location.state"))
    .withColumn("street", expr("results.user.location.street"))
    .withColumn("zip", expr("results.user.location.zip"))
    .withColumn("first_name", expr("results.user.name.first"))
    .withColumn("last_name", expr("results.user.name.last"))
    .withColumn("title", expr("results.user.name.title"))
    .withColumn("password", expr("results.user.password"))
    .withColumn("phone", expr("results.user.phone"))
    .withColumn("large_pic", expr("results.user.picture.large"))
    .withColumn("medium_pic", expr("results.user.picture.medium"))
    .withColumn("thumbnail_pic", expr("results.user.picture.thumbnail"))
    .withColumn("registered", expr("results.user.registered"))
    .withColumn("username", expr("results.user.username"))
    .drop("results")
)

# final_df.show()
final_df.printSchema()






















