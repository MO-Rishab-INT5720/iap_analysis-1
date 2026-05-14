# Databricks notebook source
import pandas as pd
import sys
import logging
from datetime import datetime, date
import os
import boto3

# COMMAND ----------

import logging

logger = logging.getLogger("my_logger")
logger.setLevel(logging.INFO)

# Prevent duplicate handlers
if not logger.handlers:
    handler = logging.StreamHandler()
    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
    )
    handler.setFormatter(formatter)
    logger.addHandler(handler)