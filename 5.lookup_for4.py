# Databricks notebook source
dbutils.widgets.text("week_day","7")

# COMMAND ----------

var_week=int(dbutils.widgets.get("week_day"))

# COMMAND ----------

dbutils.jobs.taskValues.set("week_day",value=var_week)