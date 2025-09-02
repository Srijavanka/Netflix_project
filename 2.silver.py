# Databricks notebook source
# MAGIC %md
# MAGIC silver notebooks lookups table

# COMMAND ----------

dbutils.widgets.text("sourcefolder","netflix_directors")
dbutils.widgets.text("targetfolder","netflix_directors")

# COMMAND ----------

# MAGIC %md
# MAGIC Variables
# MAGIC

# COMMAND ----------

var_source=dbutils.widgets.get("sourcefolder")
var_target=dbutils.widgets.get("targetfolder")

# COMMAND ----------

df=spark.read.format("csv")\
    .option("header",True)\
    .option("inferSchema",True)\
    .load(f"abfss://bronze@netflixsrija.dfs.core.windows.net/{var_source}")

# COMMAND ----------

display(df)

# COMMAND ----------

df.write.format("delta").mode("append").option("path",f"abfss://sliver@netflixsrija.dfs.core.windows.net/{var_target}").save()