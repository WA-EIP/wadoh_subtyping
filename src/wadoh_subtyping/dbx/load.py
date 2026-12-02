import polars as pl
from wadoh_subtyping import helpers
from wadoh_subtyping import rematch_funcs
from datetime import date
import os 
from databricks.sdk.runtime import *
from sparkpl.converter import spark_to_polars, polars_to_spark
from pyspark.sql import functions as F
from src.wadoh_subtyping.dbx import helpers as dbx_helpers

def create_review_file(review_df):
    review_cols = [
                'submission_number',
                'internal_create_date',
                'CASE_ID',
                'first_name_clean',
                'last_name_clean',
                'first_name_clean_right',
                'last_name_clean_right',
                'submitted_dob',
                'submitted_collection_date',
                'reference_collection_date',
                'business_day_count',
                'match_ratio',
                'reverse_match_ratio',
                # 'matched',
                # 'reverse_matched'
            ]
    # combine the review dfs if they are both filled
    if len(review_df) > 0:
        review = (
            review_df
            .unique(subset='submission_number')
            .select(review_cols)
        )
        return review
    elif len(review_df) == 0:
        print('\nNothing to add to review table.')

        return None

def write_review(review,net_drive):

    if len(review) > 0:
        # Get today's date as a string in YYYY-MM-DD format
        dir_name = f'{net_drive}/for_review/{date.today().strftime("%Y-%m-%d")}'

        # Check if the directory exists, and if not, create it
        dbutils.fs.mkdirs(dir_name)
        print("Directory is ready.")
 
        print("\nWriting review data to QA folder")
        review_to_write = (
            review
            .with_columns(
                good_match=False,
                resolved=False,
                notes=pl.lit("")
            )
        )

        # write the review files to the y drive for manual review
        review_to_write.write_csv(f"{dir_name}/fuzzy_matched_review_{date.today()}.csv")

        review_convert_types = dbx_helpers.convert_types_to_table(
            polars_to_spark(review_to_write),
            "tc_resp_net_prod.diqa.fuzzy_matched_review_tbl"
        )

        # fr = fix_null_columns(df=final_roster_string_dates)

        print('\nWriting roster to volume drive') 
        dbx_helpers.export_csv_to_volume(
            df=polars_to_spark(review_to_write),
            filename=f"fuzzy_matched_review_{date.today()}.csv",
            volume_path=f"{dir_name}",
            dbutils=dbutils
        )

def move_manual_reviewed(manual_reviewed,net_drive):
    if len(manual_reviewed) > 0:
        print("\nWriting completed manual review to archive")
        # put the manual reviewed csv in an archive
        # manual.write_csv(f"{folder}/archive/{date.today()}_reviewed.csv")

        folder = f"{net_drive}/completed_review"

        dbx_helpers.export_csv_to_volume(
            df=manual,
            filename=f"{date.today()}_reviewed.csv",
            volume_path=f"{folder}/archive",
            dbutils=dbutils
        )

        # remove the previous from the completed folder
        files = dbutils.fs.ls(folder)

        csv_files = [f for f in files if f.path.lower().endswith(".csv")]

        print(f"\nRemoving {len(csv_files)} CSV file(s) from completed_review folder")

        for f in csv_files:
            dbutils.fs.rm(f.path)

        print("Done.")

def write_roster(final_roster, volume_path_inp):
    # write the review files also to a table to keep track of them
    if len(final_roster) > 0:

        final_roster_string_dates = (
            final_roster
            .with_columns(
                DOB=pl.col('DOB').dt.strftime("%m/%d/%Y"),
                SPECIMEN_COLLECTION_DTTM=pl.col('SPECIMEN_COLLECTION_DTTM').dt.strftime("%m/%d/%Y"),
                SPECIMEN_RECEIVED_DTTM=pl.col('SPECIMEN_RECEIVED_DTTM').dt.strftime("%m/%d/%Y")
            )
            .cast(pl.String)
        )
        print('\nWriting roster to network drive') 
        # final_roster_string_dates.write_csv(f"{res.pull_res.net_drive}/subtype_roster_{date.today()}.csv")
        # fr = dbx_helpers.fix_null_columns(df=polars_to_spark(final_roster_string_dates))

        print('\nWriting roster to volume drive') 
        dbx_helpers.export_csv_to_volume(
            df=polars_to_spark(final_roster_string_dates),
            filename=f"subtype_roster_{date.today()}.csv",
            volume_path=volume_path_inp,
            dbutils=dbutils
        )

def write_cumulative_roster(query, volume_path_inp):
    spark_df = spark.sql(query)
    cumulative_roster_dedup = (
        spark_df
        .dropDuplicates(["submission_number"])
        .select(
            "submission_number",
            "internal_create_date",
            "first_name_clean",
            "last_name_clean",
            "submitted_dob",
            "submitted_collection_date",
            "reference_collection_date",
            "CASE_ID"
        )
    )

    dbx_helpers.export_csv_to_volume(
        df=cumulative_roster_dedup,
        filename=f"cumulative_subtype_roster.csv",
        volume_path="/Volumes/tc_resp_net_prod/diqa/y_drive",
        dbutils=dbutils
    )




