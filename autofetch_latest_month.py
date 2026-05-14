# Databricks notebook source
# MAGIC %run ./logger

# COMMAND ----------

import re
import logging
from datetime import datetime
from dateutil.relativedelta import relativedelta
import pandas as pd

# COMMAND ----------

from datetime import datetime
from dateutil.relativedelta import relativedelta
import re


def get_latest_monthly_insight_file(
    base_path,
    prefix="predicted_commodity_client",
    extension="parquet",
    reference_date=None
):
    """
    Fetch the latest parquet file from the previous month.

    Expected filename format:
    predicted_commodity_client_YYYY-MM-DD.parquet

    Example:
    s3://sg-ds-project/suryansh_quicksight/cross_sell_pred_file/COMMODITY/
    predicted_commodity_client_2026-04-01.parquet

    Returns:
        tuple:
            latest_file_path (str | None)
            start_date (datetime)
            end_date (datetime)
    """

    try:
        if reference_date is None:
            reference_date = datetime.now()

        # Previous month
        previous_month = reference_date - relativedelta(months=1)

        target_year = previous_month.year
        target_month = previous_month.month

        # Month boundaries
        start_date = datetime(target_year, target_month, 1)
        end_date = start_date + relativedelta(months=1) - relativedelta(days=1)

        logger.info(f"Looking for files from {target_year}-{target_month:02d}")

        if not base_path.endswith("/"):
            base_path += "/"

        logger.info(f"Listing files from: {base_path}")

        try:
            files = dbutils.fs.ls(base_path)
        except Exception:
            logger.error(f"Unable to list path: {base_path}")
            raise

        if not files:
            logger.warning(f"No files found in {base_path}")
            return None, start_date, end_date

        # predicted_commodity_client_YYYY-MM-DD.parquet
        pattern = rf"{prefix}_(\d{{4}})-(\d{{2}})-(\d{{2}})\.{extension}$"

        matching_files = []

        for file in files:

            file_name = file.name

            match = re.search(pattern, file_name)

            if match:

                file_year = int(match.group(1))
                file_month = int(match.group(2))
                file_day = int(match.group(3))

                if (
                    file_year == target_year
                    and file_month == target_month
                ):

                    file_date = datetime(
                        file_year,
                        file_month,
                        file_day
                    )

                    matching_files.append(
                        (file.path, file_date)
                    )

                    logger.debug(f"Matched file: {file_name}")

        if not matching_files:

            logger.warning(
                f"No files found for "
                f"{target_year}-{target_month:02d}"
            )

            return None, start_date, end_date

        # Latest file by date
        matching_files.sort(
            key=lambda x: x[1],
            reverse=True
        )

        latest_file, latest_date = matching_files[0]

        logger.info(
            f"Latest file selected: "
            f"{latest_file.split('/')[-1]} "
            f"(date: {latest_date.date()})"
        )

        logger.info(
            f"Total files found for month: "
            f"{len(matching_files)}"
        )

        return latest_file, start_date, end_date

    except Exception as e:

        logger.error(
            f"Error finding latest monthly insight file: {e}",
            exc_info=True
        )

        raise

# COMMAND ----------

# def get_latest_monthly_insight_file(
#     base_path,
#     prefix="CROSSSELLCOMMODITY",
#     reference_date=None
# ):
#     """
#     Fetch the latest CSV file from the previous month.

#     Returns:
#         tuple:
#             latest_file_path (str | None)
#             start_date (datetime)
#             end_date (datetime)
#     """

#     try:
#         if reference_date is None:
#             reference_date = datetime.now()

#         # previous month
#         previous_month = reference_date - relativedelta(months=1)
#         target_year = previous_month.year
#         target_month = previous_month.month

#         # month boundaries
#         start_date = datetime(target_year, target_month, 1)
#         end_date = start_date + relativedelta(months=1) - relativedelta(days=1)

#         logger.info(f"Looking for files from {target_year}-{target_month:02d}")

#         if not base_path.endswith("/"):
#             base_path += "/"

#         logger.info(f"Listing files from: {base_path}")

#         try:
#             files = dbutils.fs.ls(base_path)
#         except Exception:
#             logger.error(f"Unable to list path: {base_path}")
#             raise

#         if not files:
#             logger.warning(f"No files found in {base_path}")
#             return None, start_date, end_date

#         # PREFIX*__YYYY-MM-DD.csv
#         pattern = rf"{prefix}.*_(\d{{4}})-(\d{{2}})-(\d{{2}})\.csv$"

#         matching_files = []

#         for file in files:
#             file_name = file.name

#             match = re.search(pattern, file_name)

#             if match:
#                 file_year = int(match.group(1))
#                 file_month = int(match.group(2))
#                 file_day = int(match.group(3))

#                 if file_year == target_year and file_month == target_month:
#                     file_date = datetime(file_year, file_month, file_day)
#                     matching_files.append((file.path, file_date))
#                     logger.debug(f"Matched file: {file_name}")

#         if not matching_files:
#             logger.warning(
#                 f"No files found for {target_year}-{target_month:02d} with prefix '{prefix}'"
#             )
#             return None, start_date, end_date

#         # sort by latest date
#         matching_files.sort(key=lambda x: x[1], reverse=True)

#         latest_file, latest_date = matching_files[0]

#         logger.info(
#             f"Latest file selected: {latest_file.split('/')[-1]} (date: {latest_date.date()})"
#         )
#         logger.info(f"Total files found for month: {len(matching_files)}")

#         return latest_file, start_date, end_date

#     except Exception as e:
#         logger.error(f"Error finding latest monthly insight file: {e}", exc_info=True)
#         raise

# COMMAND ----------

# def get_latest_monthly_insight_file(base_path, prefix="CROSSSELLCOMMODITY", reference_date=None):
#     """
#     Fetch the latest CSV file from the previous month in the monthly_insights directory.
    
#     Args:
#         base_path (str): S3 base path like 's3://mofsl-bnd-dev-harmonized/datascience/trans/monthly_insights/'
#         boto3_session: Boto3 session for S3 access
#         prefix (str): File prefix to match (default: 'CROSSSELLCOMMODITY')
#         reference_date (datetime): Reference date to calculate previous month from (default: today)
    
#     Returns:
#         str: Full S3 path to the latest CSV file from previous month
        
#     Example:
#         If today is 2026-03-01, it will fetch files from 2026-02-XX
#         If files exist: CROSSSELLCOMMODITY30__2026-02-01.csv and CROSSSELLCOMMODITY30__2026-02-09.csv
#         It will return the path to CROSSSELLCOMMODITY30__2026-02-09.csv
#     """
#     try:
#         # Use provided date or today's date
#         if reference_date is None:
#             reference_date = datetime.now()
        
#         # Calculate previous month
#         previous_month = reference_date - relativedelta(months=1)
#         target_year = previous_month.year
#         target_month = previous_month.month
        
#         logger.info(f"Looking for files from {target_year}-{target_month:02d}")
        
#         # Ensure base_path ends with /
#         if not base_path.endswith('/'):
#             base_path += '/'
        
#         # # List all files in the directory
#         # logger.logger.info(f"Listing files from: {base_path}")
#         # all_files = wr.s3.list_objects(path=base_path, boto3_session=boto3_session)
        
#         # if not all_files:
#         #     logger.logger.warning(f"No files found in {base_path}")
#         #     return None
        
#         # Pattern to match files: PREFIX*__YYYY-MM-DD.csv
#         # Example: CROSSSELLCOMMODITY30__2026-02-09.csv
#         pattern = rf'{prefix}.*__(\d{{4}})-(\d{{2}})-(\d{{2}})\.csv$'
        
#         matching_files = []
#         for file_path in all_files:
#             file_name = file_path.split('/')[-1]
#             match = re.search(pattern, file_name)
            
#             if match:
#                 file_year = int(match.group(1))
#                 file_month = int(match.group(2))
#                 file_day = int(match.group(3))
                
#                 # Check if file is from the target month
#                 if file_year == target_year and file_month == target_month:
#                     file_date = datetime(file_year, file_month, file_day)
#                     matching_files.append((file_path, file_date))
#                     logger.logger.debug(f"Found matching file: {file_name} ({file_date.date()})")
        
#         if not matching_files:
#             logger.logger.warning(f"No files found for {target_year}-{target_month:02d} with prefix '{prefix}'")
#             return None
        
#         # Sort by date and get the latest
#         matching_files.sort(key=lambda x: x[1], reverse=True)
#         latest_file = matching_files[0][0]
#         latest_date = matching_files[0][1]
        
#         logger.logger.info(f"Latest file selected: {latest_file.split('/')[-1]} (date: {latest_date.date()})")
#         logger.logger.info(f"Found {len(matching_files)} total files for the month")
        
#         return latest_file
        
#     except Exception as e:
#         logger.logger.error(f"Error finding latest monthly insight file: {e}", exc_info=True)
#         raise