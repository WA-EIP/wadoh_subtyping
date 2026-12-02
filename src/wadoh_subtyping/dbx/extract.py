import polars as pl
import yaml
import duckdb as dd
from wadoh_subtyping import helpers
import wadoh_subtyping.transform as tf
from dataclasses import dataclass
import polars.selectors as cs
from pathlib import Path
from wadoh_raccoon.utils.helpers import save_raw_values
from sparkpl.converter import spark_to_polars
from databricks.sdk.runtime import *
from pathlib import Path
import glob




@dataclass
class PullResult:
    respnet: pl.DataFrame
    respnet_wizard: pl.DataFrame
    respnet_investigation: pl.DataFrame
    phl_df: pl.DataFrame
    received_submissions_df: pl.DataFrame
    base_cols: list

# create the types
@dataclass
class PHLTables:
    phl_df: pl.DataFrame 
    received_submissions_df: pl.DataFrame
    base_cols: list

# create the types
@dataclass
class WDRSTables:
    respnet_investigation: pl.DataFrame 
    respnet_wizard: pl.DataFrame

def phl_tables(query, dbx: bool=False) -> PHLTables:
    """ Read PHL

    Usage
    -----
    To be run after initialization of the data_processor class.
    This function reads in data from LIMS. It uses the LIMS connection found in Azure KeyVault and pulls in the subtyping table. 
    See the repo's README for more information on setting up the KeyVault connection. 

    Returns
    -------
    phl_df: pl.DataFrame
        a Polars dataframe containing PHL data
    received_submissions_df: pl.DataFrame
        a Polars dataframe containing a receipt of the PHL data in json format
    base_cols: list
        a list of col names used throughout the process for easy reference


    Examples
    --------
    
    ```python
    import src.subtype_link.utils.pulls as pulls

    phl_df, received_submissions_df, base_cols = pulls.phl_tables()
    ```

    it will save a receipt of the data as a json column in the received_submissions_tbl in duckdb

    ```python
    # make received submissions df
    # useful for collecting all submissions in the same format
    received_submissions_df = (
        helpers.save_raw_values(df_inp=phl,primary_kel_col="PHLAccessionNumber")
    )

    # unnest it to get the submission_number
    # subset out records from df_to_process_inp with submission number in list_to_fuzzy, assign to submissions_to_fuzzy_df
    phl_df = (
        received_submissions_df
        .unnest(pl.col("raw_inbound_submission"))
        .select(sorted(base_cols))
    )
    ```

    """

    spark_df = spark.sql(query)
    phl = spark_to_polars(spark_df)

    base_cols = ["submission_number", "internal_create_date"] + phl.columns 

    # make received submissions df
    # useful for collecting all submissions in the same format
    received_submissions_df = (
        save_raw_values(df_inp=phl,primary_key_col="PHLAccessionNumber")
    )

    # unnest it to get the submission_number
    # subset out records from df_to_process_inp with submission number in list_to_fuzzy, assign to submissions_to_fuzzy_df
    phl_df = (
        received_submissions_df
        .unnest(pl.col('raw_inbound_submission'))
        .select(sorted(base_cols))
    )

    pt = PHLTables(
        phl_df=phl_df,
        received_submissions_df=received_submissions_df,
        base_cols=base_cols
    )

    return pt

def wdrs_tables(
    respnet_investigation_query, 
    respnet_wizard_query
) -> WDRSTables:
    """ Pull WDRS Tables

    Usage
    -----
    Call this to read in tables from WDRS.

    Returns
    -------
    cases: pl.DataFrame
        entire table demographics filtered to just be RESPNET cases
    respnet: pl.DataFrame
        respnet_investigation table

    Examples
    --------
    ```python
    import src.subtype_link.utils.pulls as pulls

    # pull in cases and respnet table
    cases, respnet = pulls.wdrs_tables()
    ```
    """


    respnet_investigation_df = spark.sql(respnet_investigation_query)
    respnet_investigation = spark_to_polars(respnet_investigation_df)

    respnet_wizard_df = spark.sql(respnet_wizard_query)
    respnet_wizard = spark_to_polars(respnet_wizard_df)

    wt = WDRSTables(
        respnet_investigation=respnet_investigation,
        respnet_wizard=respnet_wizard
    )

    return wt

def run_pulls(respnet_investigation_query, respnet_wizard_query, query):
    """ Pull All Data

    Usage
    -----
    Runs PHL, WDRS, and internal table pulls.
    You need access to Azure KeyVault to get the WDRS server info. See README for more info.

    Returns: Entire table and respnet tables

    Returns
    -------
    phl_df: pl.DataFrame
        a Polars dataframe containing PHL data
    received_submissions_df: pl.DataFrame
        a Polars dataframe containing a receipt of the PHL data in json format
    base_cols: list
        a list of col names used throughout the process for easy reference
    respnet: pl.DataFrame
        a Polars dataframe containing joined respnet tables
    respnet_wizard: pl.DataFrame
        a Polars dataframe containing the respnet wizard table
    respnet_investigation: pl.DataFrame
        a Polars dataframe containing the respnet investigation table

    Examples
    --------
    Call in the class and it will execute this init function:

    ```python
    import src.subtype_link.processor as processor

    # ---- run processor ---- #
    # the processor contains general pulls and objects used in all processing (WDRS pulls, duckdb pull, etc)
    instance = processor.data_processor()
    ```

    Then you can call in specific objects if you want, like specific tables init read in:
    
    ```python
    result = processor.run_pulls()

    respnet_table = result.respnet_table
    ```

    """

    pt = phl_tables(query)
    wt = wdrs_tables(respnet_investigation_query, respnet_wizard_query)

    # join the respnet tables together to get all possible cases
    # there are records in the wizard that aren't in investigation - they might not have a lab completed
    respnet = (
        wt.respnet_wizard
        .join(wt.respnet_investigation,how="left",on='CASE_ID')
        .rename({'SPECIMEN__COLLECTION__DTTM': 'SPECIMEN_COLLECTION_DTTM'})
    )

    return PullResult(
        respnet=respnet,
        respnet_wizard=wt.respnet_wizard,
        respnet_investigation=wt.respnet_investigation,
        phl_df=pt.phl_df,
        received_submissions_df=pt.received_submissions_df,
        base_cols=pt.base_cols
        )

def pull_manual_reviewed_files_dbx(review_path,phl_table,pull_res):
    # first need to combine with rematch roste

    files = glob.glob(review_path)

    if files:
        manual = pl.read_csv(f"{review_path}/*.csv")

        manual_reviewed_ = (
            manual
            # join it to the full table to get the subtyping info
            .join(phl_table,how="inner",on="submission_number", suffix="_joined") # need suffix cus duplicate col names
        )
        # now transform the table to get the cols in the correct format for WDRS rosters
        manual_reviewed = (
            tf.transform(df=manual_reviewed_)
            .with_columns(pl.col('CASE_ID').cast(pl.String)) #convert CASE_ID type because types suck in python
        )
    else: 
        manual_reviewed = pl.DataFrame()
        manual = pl.DataFrame()

    if len(manual_reviewed) > 0:
        print("\nAdd records that were reviewed")
        create_df_roster = (
            tf.create_roster(
                matched_and_transformed_df=manual_reviewed,
                respnet=pull_res.respnet
            )
        )
        reviewed_roster = (
            tf.dedup_roster(
                roster_inp=create_df_roster,
                reference_inp=pull_res.respnet
            )
        )
    else:
        reviewed_roster = pl.DataFrame()
    
    return reviewed_roster
