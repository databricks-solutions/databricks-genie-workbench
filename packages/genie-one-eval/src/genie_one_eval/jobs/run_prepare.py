# Databricks notebook source
# Genie One Eval, task 1 of 4: create the tables if missing and snapshot the question set.

# COMMAND ----------

from genie_one_eval.jobs.entry import run_task

run_task("prepare")
