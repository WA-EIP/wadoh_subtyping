import polars as pl
import polars.selectors as cs
from wadoh_subtyping import transform as tf, qa
from dataclasses import dataclass
from databricks.sdk.runtime import *
from sparkpl.converter import spark_to_polars

@dataclass
class WrangleResult:
    phl_df_filtered: pl.DataFrame
    submissions: pl.DataFrame
    past_rostered: pl.DataFrame

def get_submissions(pull_res, dbx=False):
    """ Wrangle PHL

    Usage
    -----
    To be called after the read_pulls() function.

    Parameters
    ----------
    pull_res: class
        a class containing all the table pulls. see processor.read_pulls()

    Returns
    -------
    transformed_df: pl.DataFrame
        a Polars dataframe containing transformed PHL data
    qa_issues: pl.DataFrame
        a Polars dataframe containing records with QA issues
    no_qa_issues: pl.DataFrame
        a Polars dataframe with records that are cleared to send to fuzzy matching
    submissions_to_fuzzy: pl.DataFrame
        records to be sent to fuzzy matching, like no_qa_issues but with only necessary columns

    Examples
    --------

    ```python
    from src.subtype_link import processor

    result = processor.run_pulls()
    ```
    Now call the wrangle_phl() function

    ```python
    wrangled_dfs = processor.wrangle_phl(pull_res=result)
    ```
    And you can get the dataframes like this:

    ```python
    wrangled_dfs.qa_issues

    wrangled_dfs.no_qa_issues
    ``` 

    """
    # make date cols
    phl_df_temp = (
        # tf.transform(df=pull_res.phl_df)
        pull_res.phl_df
        .with_columns(
            pl.col('PatientBirthDate').dt.date(),
            pl.col('SpecimenDateCollected').dt.date()
        )
    )

    # pull in past rostered data to anti join
    if dbx:
        spark_df = spark.sql("SELECT * FROM tc_resp_net_prod.diqa.rostered_tbl")
        old = spark_to_polars(spark_df)
        rs = spark.sql("SELECT * FROM tc_resp_net_prod.diqa.received_submissions")
        received_submissions = spark_to_polars(rs)
    else:
        # filter out the ones already pushed to WDRS
        old = pull_res.con.sql("SELECT * FROM rostered_tbl").pl()
        received_submissions = pull_res.con.sql("SELECT * FROM received_submissions").pl()

    
    phl_df_filtered = (
        phl_df_temp
        # Remove records that have already been added to WDRS
        # Records have a unique PHLAccessionNumber (submission_number)
        # that are unique per lab result
        .join(
            pull_res.respnet.select(["SPECIMEN__ID__ACCESSION__NUM__MANUAL"]),
            left_on='submission_number',
            right_on="SPECIMEN__ID__ACCESSION__NUM__MANUAL",
            how='anti'
        )
    )

    # remove this, look at all labs
    # main_labs = "Kadlec Regional Medical Center|Labcorp Portland|Laboratories NW / Multicare|Laboratories Northwest|Providence Reg Med Ctr - Everett|Providence Everett Medical Center|Multicare Deaconess Hospital"
    
    # if there are failed fuzzy matching, run checks to see if there are numbers in the last name/first name cols match to WDRS MRN,
    # and then check if SubmitterPatientNumber matches WDRS MRN, regardless of lab

    # save outputs of what matched via MRN matching to keep account of what happened when. 

    # also keep track of when there is no specimen collection date 

    # add the MRN matched to the roster/rest of the pipeline

    submissions = (
        phl_df_filtered
        .unique(subset=['submission_number'])
        .with_columns(
            pl.when(
                # (pl.col('SubmitterName').str.contains(main_labs)) &
                # check if names columns have numbers in them.. if they do, send to ID matching
                ((pl.col("PatientFirstName").str.contains(r"\d")) | (pl.col("PatientLastName").str.contains(r"\d")))
                # this makes WA1087891 slip through, it doesn't have a birth date but does have a number. it should be sent
                # through to fuzzy matching
                # i had it this way because missing birthdates shouldnt be sent to matching. figure out a way to flag these ones for review
                # ((pl.col('PatientBirthDate').is_null()) & (pl.col("SubmitterPatientNumber").is_not_null())) 
            )
            .then(True)
            .otherwise(False)
            .alias('send_to_id_matching')
        )
    )

    # check for WA1087891 it should go through fuzzy matching, not id matching

    return WrangleResult(
        phl_df_filtered=phl_df_filtered,
        submissions=submissions,
        past_rostered=old
    )

def combine_the_rosters(res, reviewed_roster):
    # you need to make every single column a string or else the whole process will freak out

    # Take the roster that has ID matches and fuzzy matches and create a roster from them
    if len(res.combined_roster) > 0:

        print('Create roster')
        create_roster = (
            tf.create_roster(
                matched_and_transformed_df=res.combined_roster,
                respnet=res.pull_res.respnet
            )
        )

        roster = (tf.dedup_roster(roster_inp=create_roster,reference_inp=res.pull_res.respnet))

    elif len(res.combined_roster)==0:
        print('Exit: normal roster is empty')

        roster = pl.DataFrame()


    # If there are any records in manually reviewed_roster, combine it with the main roster
    if len(roster) > 0 and len(reviewed_roster)>0:
        print("Add reviewed records to roster")
        final_roster = pl.concat([
            roster,
            reviewed_roster
        ])

    elif len(roster)==0 and len(reviewed_roster)>0:
        print("Completed manual reviews record found, but no regular roster")
        final_roster = reviewed_roster

    elif len(roster) > 0 and len(reviewed_roster)==0:
        print("No review records to append to roster")
        final_roster = roster

    else:
        final_roster = pl.DataFrame()


    return final_roster