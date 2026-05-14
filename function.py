# Databricks notebook source
# MAGIC %run ./config

# COMMAND ----------

# MAGIC %run /Workspace/Users/suryanshagarwal@motilaloswal.com/commodity_analysis/logger

# COMMAND ----------

import pandas as pd
import numpy as np
import os
import boto3
from datetime import date, timedelta

# COMMAND ----------

def get_month_date_range(offset_months: int = 0):
    """
    Returns start and end date for a given month offset.
    offset_months = 0 → current month
    offset_months = -1 → previous month
    offset_months = +1 → next month
    """
    today = date.today()
    
    # move to target month
    month = (today.month - 1 + offset_months) % 12 + 1
    year = today.year + ((today.month - 1 + offset_months) // 12)
    
    start_date = date(year, month, 1)
    # get next month start and then subtract 1 day
    next_month = (start_date.replace(day=28) + timedelta(days=4)).replace(day=1)
    end_date = next_month - timedelta(days=1)
    print(f"Start Date: {start_date}, End Date: {end_date}")
    
    return start_date, end_date

# COMMAND ----------

def create_conversion_summary(df,pred_df):
    try:
        logger.info("Creating Conversion Summary DataFrame")
        client_summary = df.groupby('clientcode').agg({'orderdate':'min', 'revenue' :'sum',
                                    'volume_marketrate': 'sum'}).reset_index()
        final_df = pred_df.merge(client_summary, left_on='client_code', right_on='clientcode', how='left')

        # Add isconverted column: 1 if client has MTF transactions (present in result), 0 otherwise
        final_df['isconverted'] = final_df['clientcode'].notna().astype(int)
        # Extract month from the data being processed
        month_from_data = pd.to_datetime(df['orderdate'].min()).to_pydatetime().replace(day=1)
        final_df['Month'] = month_from_data
        #Data type conversions
        final_df['insert_dt'] = pd.to_datetime(final_df['insert_dt'])
        final_df['Month'] = pd.to_datetime(final_df['Month'])
        final_df['mobile'] = pd.to_numeric(final_df['mobile'], errors='coerce')  #pd.to_numeric(df["col"], errors="coerce")
        final_df['model_prob'] = pd.to_numeric(final_df['model_prob'], errors='coerce')
        final_df['decile_prob'] = pd.to_numeric(final_df['decile_prob'], errors='coerce')
        final_df['isconverted'] = pd.to_numeric(final_df['isconverted'], errors='coerce')
        #final_df['rev_cat'] =   final_df['rev_cat'].astype('str')
        final_df['revenue'] = final_df['revenue'].astype('float64')
        final_df['volume_marketrate'] = final_df['volume_marketrate'].astype('float64')
        logger.info("Conversion Summary DataFrame created successfully")
        
        return final_df[cols]
    except Exception as e:
        logger.error("Error occurred while creating conversion summary", exc_info=True)