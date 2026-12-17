# Databricks notebook source
# Genie One Eval, an asking run: one task of a one-time run as an asking group. It clears the group's Genie
# One history (mode clear) or asks its questions (mode ask), and exits with JSON for the ask task to read through
# runs/get-output. It never asks who it is and writes no table.

# COMMAND ----------

from genie_one_eval.jobs.group_child import child_main

child_main()
