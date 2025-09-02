# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

# DBTITLE 1,i
df=spark.read.format("delta").option("header",True).option("inferSchema",True).load("abfss://bronze@netflixsrija.dfs.core.windows.net/netflix_titles")

# COMMAND ----------

df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC removing the null from column

# COMMAND ----------

df=df.fillna({"duration_minutes":0,"duration_seasons":1})

# COMMAND ----------

df.display()

# COMMAND ----------

df=df.withColumn("duration_minutes",col("duration_minutes").cast(IntegerType()))\
    .withColumn("duration_seasons",col("duration_seasons").cast(IntegerType()))

# COMMAND ----------

df.printSchema()

# COMMAND ----------

df.display()

# COMMAND ----------



# COMMAND ----------

df=df.withColumn("short_title",split(col("title"),":")[0])\
    .withColumn("rating",split(col("rating"),"-")[0])

display(df)

# COMMAND ----------

df=df.withColumn("Type_flag",when(col("type")=="TV Show",2)\
                            .when(col("type")=="Movie",1)\
                                .otherwise(0))
display(df)

# COMMAND ----------

from pyspark.sql.window import Window
df=df.withColumn("duration_rank",dense_rank().over(Window.orderBy(col("duration_minutes").desc())))

# COMMAND ----------

display(df)

# COMMAND ----------

df_vis=df.groupBy("type").agg(count("*").alias("totol_count"))
df_vis.display()

# COMMAND ----------

display(df)

# COMMAND ----------

df.write.format("delta").mode("overwrite").option("path","abfss://sliver@netflixsrija.dfs.core.windows.net/netflix_titles").save()

# COMMAND ----------

