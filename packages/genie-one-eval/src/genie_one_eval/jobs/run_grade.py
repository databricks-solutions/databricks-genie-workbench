# Databricks notebook source
# Genie One Eval, task 3 of 4: run the exact checks, combine repeats, then run
# mlflow.genai.evaluate over the recorded traces (Feedback built from those scores).

# COMMAND ----------

from genie_one_eval.jobs.entry import run_task

run_task("grade")
