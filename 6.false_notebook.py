# Databricks notebook source
var=dbutils.jobs.taskValues.get(taskKey="week_day_lookup",key="week_day")

# COMMAND ----------

print(var)