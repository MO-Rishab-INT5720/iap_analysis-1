# Databricks notebook source
def save_csv_to_s3(df, final_file_path, temp_local_path="/dbfs/tmp/output.csv"):
    """
    Save dataframe as a single CSV file safely.

    Prevents DBFS path errors & ensures reliable saving.
    """

    import os

    try:
        # convert Spark → pandas if needed
        if hasattr(df, "toPandas"):
            df = df.toPandas()

        # ensure directory exists
        os.makedirs(os.path.dirname(temp_local_path), exist_ok=True)

        # remove old temp file if exists
        if os.path.exists(temp_local_path):
            os.remove(temp_local_path)

        # write CSV locally (DBFS FUSE path)
        df.to_csv(temp_local_path, index=False)

        # convert to DBFS URI path
        dbfs_path = temp_local_path.replace("/dbfs", "dbfs:")

        # move to S3
        dbutils.fs.mv(dbfs_path, final_file_path, True)

        print(f"✅ Saved single CSV file to: {final_file_path}")

    except Exception as e:
        print(f"❌ Failed to save CSV: {e}")
        raise

# COMMAND ----------

def save_parquet_to_s3(df, final_file_path, temp_local_path="/dbfs/tmp/output.parquet"):
    """
    Save dataframe as a single parquet file safely.

    Prevents DBFS path errors & ensures reliable saving.
    """

    import os

    try:
        # convert Spark → pandas if needed
        if hasattr(df, "toPandas"):
            df = df.toPandas()

        # ensure directory exists
        os.makedirs(os.path.dirname(temp_local_path), exist_ok=True)

        # remove old temp file if exists
        if os.path.exists(temp_local_path):
            os.remove(temp_local_path)

        # write parquet locally (DBFS FUSE)
        df.to_parquet(temp_local_path, index=False)

        # convert to DBFS URI path
        dbfs_path = temp_local_path.replace("/dbfs", "dbfs:")

        # verify file exists before moving
        if not dbutils.fs.ls("dbfs:/tmp"):
            raise Exception("Temp file not created in DBFS")

        # move to S3
        dbutils.fs.mv(dbfs_path, final_file_path, True)

        print(f"✅ Saved single parquet file to: {final_file_path}")

    except Exception as e:
        print(f"❌ Failed to save parquet: {e}")
        raise