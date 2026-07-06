import os
from pyspark.sql import SparkSession
from pyspark import SparkConf, SparkContext
from collections import namedtuple

JAVA_HOME = r"C:\Users\HP\.jdks\ms-17.0.19"
HADOOP_HOME = r"C:\Users\HP\IdeaProjects\spark-first\hadoop"

os.environ["JAVA_HOME"] = JAVA_HOME
os.environ["HADOOP_HOME"] = HADOOP_HOME
os.environ["PATH"] = (
        JAVA_HOME + r"\bin;" +
        HADOOP_HOME + r"\bin;" +
        os.environ["PATH"]
)

# Build sprakContext and sparkSession
conf = (
    SparkConf()
    .setAppName("recall_rdd")
    .setMaster("local[*]")
    .set("spark.driver.host", "localhost")
    .set("spark.default.parallelism", "1")
)
sc = SparkContext(conf=conf)
spark = (
    SparkSession.builder
    .appName("recall_rdd")
    .getOrCreate()
)

"""

print("===========STARTED============")
a=2
print(a)

b=a+2
print(b)

c="zeyobron"
print(c)

d=c+" Analytics"
print(d)

e = [1,2,3,4]
print(e)
print(len(e))

######### Convert a list to a RDD #########
#### Parallelize method in RDD converts list to a RDD ####

print()
rddlis = sc.parallelize(e)
print(rddlis.collect())

addlis = rddlis.map(lambda x:x+2)
print()
print(addlis.collect())

print()
mullis = rddlis.map(lambda x:x*10)
print(mullis.collect())

print()
sublis = rddlis.map(lambda x:x-1)
print(sublis.collect())

print()
divlis = rddlis.map(lambda x:x/2)
print(divlis.collect())

print()
floordivlis = rddlis.map(lambda x:x//2)
print(floordivlis.collect())

print()
modlis = rddlis.map(lambda x:x%2)
print(modlis.collect())


##### Do filter #####
print()
fillis1 = rddlis.filter(lambda x: x>2)
print(fillis1.collect())

print()
fillis2 = rddlis.filter(lambda x: x>2 and x<8)
print(fillis2.collect())

####### Iterate every element of the list do flat split with ~ delimiter   ######
####### ["A~B", "C~D"]  =  ["A", "B", "C", "D",]  (Split & Flattened) #######
####### Flattening means making every element as a separate element #######

print()
flis = ["A~B" , "C~D"]
frdd = sc.parallelize(flis)
print(frdd.collect())
print()

# map     : only do SPLIT : EG :: [['A', 'B'], ['C', 'D']]
mapdata = frdd.map(lambda x: x.split("~"))
print(mapdata.collect())

# VS

# flatmap : SPLIT + FLAT  : EG :: ['A', 'B', 'C', 'D']
flatmapdata = frdd.flatMap(lambda x: x.split("~"))
print(flatmapdata.collect())

###### concat "Chandra" with each element of the stringlis ######
stringlis = ["Dinesh", "Tinesh", "Himesh"]

srdd = sc.parallelize(stringlis)
print(srdd.collect())

print()
concatsrdd = srdd.map(lambda x: x + " Chandra")
print(concatsrdd.collect())

##### Replace every -esh with -kkdd #####
print()
replacesrdd = srdd.map(lambda x: x.replace("esh","kkdd"))
print(replacesrdd.collect())

"""

"""

print("============= START =============")
print()

####################################################################
### ["State->TN~City->Chennai","State->Kerala~City->Trivandrum"] ###
### process this list and finally generate 2 lists               ###
### states = ["TN" , "Kerala"]                                   ###
### cities = ["Chennai" , "Trivandrum"]                          ###
####################################################################

lis = [
    "State->TN~City->Chennai",
    "State->Kerala~City->Trivandrum",
]
rdd = sc.parallelize(lis,1)
rdd.foreach(print)
print()
print("============= DONE =============")
print()

rdd = rdd.flatMap(lambda x: x.split("~"))
rdd.foreach(print)
print()
print(rdd.collect())
print()
print("============= Split & Flat DONE =============")
print()

StateRdd = rdd.filter(lambda x: 'State->' in x)
print(StateRdd.collect())
print()
print("============= State RDD DONE =============")
print()

CitiesRdd = rdd.filter(lambda x: 'City->' in x)
print(CitiesRdd.collect())
print()
print("============= Cities RDD DONE =============")
print()

state = StateRdd.map(lambda x: x.replace("State->",""))
city = CitiesRdd.map(lambda x: x.replace("City->",""))
print(f"States = {state.collect()}")
print()
print(f"City = {city.collect()}")
print()
print("============= Task DONE =============")

print()
print("================== Read .txt file ==================")
print()
txtData = sc.textFile("state.txt")
# txtData.foreach(print)


#######################################################
#######################################################
######                                           ######
######     1) Read usdata.csv file               ######
######     2) filter rows whose length > 200     ######
######     3) Flatten the results with ','       ######
######     4) Remove '_' from results            ######
######     5) Concatenate ',zeyo' to results     ######
######     6) Write the results to the file      ######
######                                           ######
#######################################################
#######################################################


print()
print("================== Read .csv file ==================")
print()
csvData = sc.textFile("usdata.csv")
# csvData.foreach(print)

csvDataRdd = csvData.filter(lambda x: len(x) > 200)
csvDataRdd.foreach(print)
print()
print("================== Filtered usdata.csv ==================")
print()

csvDataRdd = csvDataRdd.flatMap(lambda x: x.split(","))
csvDataRdd.foreach(print)
print()
print("================== flatten the filtered csvDataRdd ==================")
print()

csvDataRdd = csvDataRdd.map(lambda x: x.replace("-",""))
csvDataRdd.foreach(print)
print()
print("================== HYPEN Removed ==================")
print()

csvDataRdd = csvDataRdd.map(lambda x: x + ",zeyo")
csvDataRdd.foreach(print)
print()
print("================== appened ,zeyo file ==================")
print()

csvDataRdd.saveAsTextFile("file:///S:/writefile/csvDataRdd/")
print()
print("================== write file success ==================")
print()
print("================== Task Done ==================")


#######################################################
#######################################################
######                                           ######
######     1) Read dt.txt file                   ######
######     2) Filter rows contains "Gymnastic"   ######
######     3) filter rows contains "Gymnastic"   ######
######        and cash                           ######
######                                           ######
#######################################################
#######################################################


dtData = sc.textFile("dt.txt")
dtData.foreach(print)
print()
print("================== Read dt.txt file ==================")
print()

dtRdd = dtData.filter(lambda x: 'Gymnastics' in x)
dtRdd.foreach(print)
print()
print("================== single filter ==================")
print()

dtRdd = dtData.filter(lambda x: ('Gymnastics' in x) & ('cash' in x))
dtRdd.foreach(print)
print()
print("================== multifilter ==================")
print()


####################################################
####################################################
#####                                          #####
#####   Task: to do column filter              #####
#####   1) read dt.txt file                    #####
#####   2) split it by comma                   #####
#####   3) create named tuple and impose or    #####
#####       give them to each column           #####
#####   4) do column filter in 5th column      #####
#####       that search for records that       #####
#####       have gymnastic word                #####
#####                                          #####
####################################################
####################################################


dtRdd = dtData.map(lambda x: x.split(","))
dtRdd.foreach(print)
print()
print("================== split by comma ==================")
print()

column_lis = ['id','data','amount','category','product','mode']
Columns = namedtuple("Columns",column_lis)

dtRdd = dtRdd.map(lambda x: Columns(x[0],x[1],x[2],x[3],x[4],x[5]))
dtRdd.foreach(print)
print()
print("================== column imposed ==================")
print()

dtRdd.filter(lambda x: 'Gymnastic' in x.product).foreach(print)
print()
print("================== Column filter applied ==================")
print()

df = dtRdd.toDF()
df.show(truncate=0)

print()
print(f"df numPartition = {df.rdd.getNumPartitions()}")
print()

df.write.mode("overwrite").parquet("file:///S:/writefile/dtRdd/")
print("=============== converted to DF, checked numPartition, write to parquet =================")

"""




"""
Bonus Challenge

Input: [
    "State->TN~City->Chennai~Country->India",
    "State->KA~City->Bangalore~Country->India",
    "State->MH~City->Mumbai~Country->India"
]

###############################################################
###############################################################
#####                                                     #####
#####   RDD Practice Task:                                #####
#####                                                     #####
#####   1) Create an RDD using the given list             #####
#####   2) Split every record using "~"                   #####
#####   3) Extract all the states                         #####
#####   4) Extract all the cities                         #####
#####   5) Extract all the countries                      #####
#####   6) Count the total number of states               #####
#####   7) Remove duplicate states                        #####
#####   8) Sort the states alphabetically                 #####
#####   9) Convert the final states RDD into              #####
#####      a DataFrame                                    #####
#####  10) Save the DataFrame as a Parquet file           #####
#####                                                     #####
###############################################################
###############################################################

"""


# Stop sparkContext and sparkSession after completing everything
sc.stop()
spark.stop()
