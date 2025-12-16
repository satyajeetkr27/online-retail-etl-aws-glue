import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext, DynamicFrame
from awsglue.job import Job
from pyspark.sql.functions import (row_number, col, when, to_timestamp, year, month, trim, lower, round)
from pyspark.sql.window import Window

# Read job arguments
args = getResolvedOptions(sys.argv, ['JOB_NAME'])

# Initialize spark and glueContext
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
logger = glueContext.get_logger()

#Initialize Glue job
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

#Use legacy parser
spark.conf.set("spark.sql.legacy.timeParserPolicy","LEGACY")

#Read data from glue data catalog
dynamic_frame = glueContext.create_dynamic_frame.from_catalog(database="online_retail", table_name="raw")

#Convert to dataframe
df = dynamic_frame.toDF()

#Schema cleaning and standardization
df = df.select(
    trim(col("invoiceno")).alias("invoice_no"),
    trim(col("stockcode")).alias("stock_code"),
    trim(col("description")).alias("description"),
    col("quantity").alias("quantity"),
    trim(col("invoicedate")).alias("invoice_date"),
    col("unitprice").alias("unit_price"),
    col("customerid").alias("customer_id"),
    trim(col("country")).alias("country")
    )

#Missing and invalid data handling
df = df.filter(
    col("invoice_no").isNotNull() &
    col("customer_id").isNotNull() &
    (col("unit_price")>0) &
    (col("quantity")>0)
    )

#Date Normalization
df = df.withColumn("invoice_ts", to_timestamp(col("invoice_date"), "dd/MM/yyyy HH:mm"))
df = df.filter(col("invoice_ts").isNotNull())
df = df.withColumn("year", year(col("invoice_ts"))).withColumn("month", month(col("invoice_ts")))

#Deduplication using window function
w = Window.partitionBy("invoice_no", "stock_code").orderBy(col("invoice_ts").desc())
df = df.withColumn("rn", row_number().over(w)).filter(col("rn") == 1).drop("rn")

#Add few new columns
df = df.withColumn("total_sales", round(col("unit_price")*col("quantity"),2))
df = df.withColumn("order_category", when(col("total_sales")>=1000, "High").when(col("total_sales")>=500, "Medium").otherwise("Low"))

#Final table ready columns
final_df = df.select("invoice_no", "stock_code", "description", "quantity", "unit_price", "customer_id", "country", "total_sales", "order_category", "invoice_ts", "year", "month")

#For debug visibility
logger.info("Final table data")
final_df.show(10, truncate=False)

#Merging partitions
df_coalesced = final_df.coalesce(1)

#Convert back to dynamic_frame
final_dyf = DynamicFrame.fromDF(df_coalesced, glueContext, "final_dyf")

#Write parquet(partitoned)
glueContext.write_dynamic_frame.from_options(frame=final_dyf, connection_type="s3", connection_options={"path":"s3://techgeek-project/processed/", "partitionKeys": ["year","month"]}, format = "parquet")

#commit the job
job.commit()
