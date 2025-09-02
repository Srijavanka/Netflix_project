# Databricks notebook source
# MAGIC %md 
# MAGIC Incremental Data Loading Using AutoLoader

# COMMAND ----------

# MAGIC   %sql
# MAGIC   drop schema if exists netflix_catalog.net_schema;
# MAGIC   create schema netflix_catalog.net_schema;

# COMMAND ----------

checkpoint_location="abfss://sliver@netflixsrija.dfs.core.windows.net/checkpoint"

# COMMAND ----------

df=spark.readStream\
    .format("cloudFiles")\
    .option("cloudFiles.format","csv")\
    .option("cloudFiles.schemaLocation",checkpoint_location)\
    .load("abfss://raw@netflixsrija.dfs.core.windows.net/")

# COMMAND ----------

display(df)

# COMMAND ----------

df.writeStream.option("checkpointlocation",checkpoint_location)\
   .trigger(processingTime="10 seconds")\
    .start("abfss://bronze@netflixsrija.dfs.core.windows.net/netflix_titles")

# COMMAND ----------

