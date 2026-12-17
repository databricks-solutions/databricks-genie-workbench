# Databricks notebook source
# Genie One Eval generate: build one benchmark version from a scope and its plan; a run that doesn't finish fails the task.

# COMMAND ----------

from genie_one_eval.jobs.generate_entry import run_notebook

run_notebook()
