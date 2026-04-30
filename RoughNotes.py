# Databricks notebook source
def greet():
    print("Hello World!")

# COMMAND ----------

def My_wrapper(func):
    def wrapper():
        print("before greet---")
        func()
        print("greet done")
    return wrapper




# COMMAND ----------

welcome  = My_wrapper(greet)

# COMMAND ----------

welcome()

# COMMAND ----------

# MAGIC %md
# MAGIC ## # SQL for window functions and syntax
# MAGIC

# COMMAND ----------

#  select *, dense_rank() over(partition by department order by salary desc) as 'DNK' from employee
from pyspark.sql.window import Window
from pyspark.sql.functions import dense_rank, col


data = [("Adi", 27, "BLore"),
        ("Aditya", 37, "Chennai"),
        ("Adil", 17, "BLore")]

columns = ["Name", "salary", "department"]

df = spark.createDataFrame(data, columns)
windowSize = Window.partitionBy("department").orderBy(col("salary").desc())
df1 = df.withColumn("DNK", dense_rank().over(windowSize)).filter(col("DNK") == 1)


df1.show()

# COMMAND ----------

# DBTITLE 1,Cell 7
# MAGIC %sql
# MAGIC     
# MAGIC select name, continent, size, dense_rank() over(partition by continent order by size desc) as DNK
# MAGIC -- rank()over(partition by continent order by size desc) as RNK
# MAGIC -- count(supplierID) over(partition by continent) as supplierCount
# MAGIC   from  samples.bakehouse.sales_suppliers
# MAGIC   where  approved = 'Y' and size = 'XXL'
# MAGIC --   and    continent = 'Asia' 
# MAGIC group by name, continent, size
# MAGIC order by name ;
# MAGIC
# MAGIC
# MAGIC
# MAGIC select continent, count(name) as Export from (
# MAGIC select distinct name,count(distinct supplierID), continent from samples.bakehouse.sales_suppliers
# MAGIC group by name, continent
# MAGIC order by continent) tmp1
# MAGIC group by continent ;
# MAGIC -- having count(*)>1;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC describe table     samples.bakehouse.sales_suppliers
# MAGIC

# COMMAND ----------



data = [(1, "Alice", "HR", 3000),
    (2, "Bob", "HR", 4000),
    (3, "Charlie", "IT", 5000),
    (4, "David", "IT", 6000),
    (5, "Eve", "Finance", 7000),
    (6, "Frank", "Finance", 8000)]


columns = ["EMPID", "Name", "Department", "Salary"]

df = spark.createDataFrame(data,columns)
# df.write.format("delta").saveAsTable("default.DeltaEmpTable")
# df.write.format("delta").mode("overwrite").save("/mnt/delta/DeltaEmpTable")
# df.write.format("delta").mode("overwrite").save("/dbfs/FileStore/tables/DeltaEmpTable")
df.write.format("delta").mode("overwrite").saveAsTable("DeltaEmpTable")


df.show()

# COMMAND ----------

# DBTITLE 1,Cell 10
# MAGIC %sql
# MAGIC select * from DeltaEmpTable;
# MAGIC update DeltaEmpTable set Salary = Salary + 1000 where Department = 'IT';
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from DeltaEmpTable;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM DeltaEmpTable VERSION AS OF 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SELECT * FROM table_changes ('DeltaEmpTable', 1);
# MAGIC SELECT * FROM DeltaEmpTable VERSION AS OF 2;
