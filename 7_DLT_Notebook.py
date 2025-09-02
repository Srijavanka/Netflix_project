# Databricks notebook source
# MAGIC %md
# MAGIC DLT Notebook _ Gold Layer
# MAGIC

# COMMAND ----------

lookup_rules={
    "rule1": "show_id is NOT NULL"
    }

# COMMAND ----------

@dlt.table(
    name = "gold_directors"

)

@dlt.expect_all_or_drop(lookup_rules)
def my_fun():
    df=spark.readStream.format("delta").load("abfss://sliver@netflixsrija.dfs.core.windows.net/netflix_directors")
    return df


# COMMAND ----------

@dlt.table(
    name = "gold_cast"

)

@dlt.expect_all_or_drop(lookup_rules)
def my_fun():
    df=spark.readStream.format("delta").load("abfss://sliver@netflixsrija.dfs.core.windows.net/netflix_cast")
    return df


# COMMAND ----------

@dlt.table(
    name = "gold_countries"

)

@dlt.expect_all_or_drop(lookup_rules)
def my_fun():
    df=spark.readStream.format("delta").load("abfss://sliver@netflixsrija.dfs.core.windows.net/netflix_countries")
    return df


# COMMAND ----------

@dlt.table(
    name = "gold_category"

)

@dlt.expect_or_drop("rule1","show_id is not null")
def my_fun():
    df=spark.readStream.format("delta").load("abfss://sliver@netflixsrija.dfs.core.windows.net/netflix_category")
    return df


# COMMAND ----------

@dlt.table

def gold_stg_titles():
    df=spark.readStream.format("delta").load("abfss://sliver@netflixsrija.dfs.core.windows.net/netflix_titles")
    return df

# COMMAND ----------

from pyspark.sql.functions import *


# COMMAND ----------

@dlt.view

def gold_trans_titles():
    df=spark.readStream.table("LIVE.gold_stg_titles")
    df=df.withColumn("new_flag",lit(1))
    return df

# COMMAND ----------

master_data={
    "rule1":"Type_flag is not null",
    "rule2":"show_id is not null"
}

# COMMAND ----------

@dlt.table

@dlt.expect_all_or_drop(master_data)
def gold_titles():
    df=spark.readStream.table("LIVE.gold_trans_titles")
    return df