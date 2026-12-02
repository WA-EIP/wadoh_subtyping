import polars as pl
import polars.selectors as cs

import yaml
from databricks.sdk import WorkspaceClient 
import base64 
from databricks.sdk.runtime import *
from sparkpl.converter import spark_to_polars, polars_to_spark
from pyspark.sql import functions as F


def export_csv_to_volume(df, filename, volume_path,dbutils):
    """
    Write a DataFrame to the ent_seq volume as a single named CSV, cleaning up metadata files.
    
    Usage
    -----
    To be used within databricks

    Examples
    --------

    ```python
    import polars as pl
    from wadoh_raccoon.helpers import export_to_volume

    df = pl.DataFrame({"x": 1, "b": 2})
    export_csv_to_volume(df, "roster","/Volume/diqa/")
    ```

    """
    tmp_path = f"{volume_path}/tmp"
    final_path = f"{volume_path}/{filename}"
 
    record_count = df.count()
 
    if record_count > 0:
        df.coalesce(1).write.mode("overwrite") \
            .option("header", True) \
            .option("nullValue", "") \
            .csv(tmp_path)
 
        files = dbutils.fs.ls(tmp_path)
        part_file = [f.path for f in files if f.name.startswith("part-")][0]
        dbutils.fs.mv(part_file, final_path)
        dbutils.fs.rm(tmp_path, recurse=True)
 
        print(f"Written to {final_path} — {record_count} records")
    else:
        print(f"No records for today — {filename} not written")

def fix_null_columns(df):
    for field in df.schema.fields:
        if isinstance(field.dataType, NullType):
            df = df.withColumn(field.name, F.col(field.name).cast("string"))

    return df
    
def fix_null_columns_pl(df: pl.DataFrame) -> pl.DataFrame:
    null_columns = [
        name for name, dtype in df.schema.items()
        if dtype == pl.Null
    ]

    return df.with_columns(
        pl.col(name).cast(pl.String) for name in null_columns
    )

def safe_append(
    df,
    full_table_name: str,
    join_key: str
):
    target = spark.table(full_table_name)

    new_rows = df.join(
        target.select(join_key),
        on=join_key,
        how="left_anti"
    )

    new_rows.write.mode("append").saveAsTable(full_table_name)

def align_to_duckdb(df, duck_cols):
    """
    to get the duck_cols, run
    con.sql('SELECT * FROM table LIMIT 0').pl().columns
    see https://github.com/pola-rs/polars/issues/6895 for more thoughts
    
    """
    df = df.select([c for c in df.columns if c in duck_cols])
    for col in duck_cols:
        if col not in df.columns:
            df = df.with_columns(pl.lit(None).alias(col))
    return df.select(duck_cols)

# write and match columns to unity catalog.
# if the column doesnt exist in the polars dataframe, make it null and move on for christ's sake
def write_polars_to_uc(df, table_name):
    target_cols = spark.table(table_name).columns

    df = df.select([c for c in df.columns if c in target_cols])

    for col in target_cols:
        if col not in df.columns:
            df = df.with_columns(pl.lit(None).alias(col))

    df = df.select(target_cols)

    polars_to_spark(df).write.mode("append").saveAsTable(table_name)

def polars_to_spark_temp_view(spark, polars_df, view_name):
    # Step 1: Convert Polars DF to Pandas DF
    pandas_df = polars_df.to_pandas()

    # Step 2: Convert Pandas DF to Spark DF
    spark_df = spark.createDataFrame(pandas_df)

    # Step 3: Register as temp view
    spark_df.createOrReplaceTempView(view_name)

    return view_name

def quote_ident(col: str) -> str:
    """Safely quote Spark/Unity Catalog identifiers"""
    return f"`{col}`"

def safe_insert_sql_uc(
    spark, 
    catalog: str, 
    schema: str, 
    table: str, 
    source_view: str, 
    join_key: str
):
    full_table_name = f"{catalog}.{schema}.{table}"

    try:
        col_info = spark.sql(f"DESCRIBE TABLE {full_table_name}").collect()

        # keep only real column names
        cols = [
            row["col_name"]
            for row in col_info
            if row["col_name"]
            and not row["col_name"].startswith("#")
        ]

        insert_cols = ", ".join(quote_ident(c) for c in cols)
        select_cols = ", ".join(f"r.{quote_ident(c)}" for c in cols)

        join_key_q = quote_ident(join_key)

        sql = f"""
        INSERT INTO {full_table_name} ({insert_cols})
        SELECT {select_cols}
        FROM {source_view} AS r
        LEFT OUTER JOIN {full_table_name} AS rt
          ON rt.{join_key_q} = r.{join_key_q}
        WHERE rt.{join_key_q} IS NULL
        """

        spark.sql(sql)

    except Exception as e:
        print(f"Error during safe insert into {full_table_name}: {e}")


def uc_catalog_to_polars(spark,query):
    """
    Usage
    -----
    Pull from dbx catalog and output to a polars dataframe
    """
    spark_df = spark.sql(query)
    output_df = pl.from_pandas(spark_df.toPandas())
    return output_df

def df_strings(df):
    df_str = (
        df
        .with_columns(
            cs.date().cast(pl.String), 
            cs.datetime().cast(pl.String)
        )
        .unique()
    )
    return df_str

def convert_types_to_table(df, target_table: str):
    """
    Casts columns in a Spark DataFrame to match the data types
    of a Unity Catalog target table.

    Extra columns are ignored.
    Missing columns are added as NULL with the target column type.
    Output columns are ordered according to the target table schema.
    """

    target_schema = spark.table(target_table).schema
    

    for field in target_schema:
        if field.name in df.columns:
            df = df.withColumn(
                field.name,
                F.col(field.name).cast(field.dataType)
            )
        else:
            df = df.withColumn(
                field.name,
                F.lit(None).cast(field.dataType)
            )

    # Match target column order and drop any extra columns
    df = df.select([field.name for field in target_schema])

    return df

import polars as pl


def convert_types_to_df(
    df: pl.DataFrame,
    target_df: pl.DataFrame,
) -> pl.DataFrame:
    """
    Casts a Polars DataFrame to match the schema of another Polars DataFrame.

    - Extra columns are dropped.
    - Missing columns are added as NULL with the target dtype.
    - Existing columns are cast to the target dtype.
    - Output columns are ordered according to target_df.
    """

    expressions = []

    for col_name, dtype in target_df.schema.items():
        if col_name in df.columns:
            expressions.append(
                pl.col(col_name).cast(dtype)
            )
        else:
            expressions.append(
                pl.lit(None).cast(dtype).alias(col_name)
            )

    return df.select(expressions)

