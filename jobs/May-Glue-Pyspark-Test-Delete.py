import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

## @params: [JOB_NAME]
args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# Extract Data
df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(r"s3a://batch-may-15-2026-v1/cars_data/landing_zone/")

# Tranformation
df = df.select('manufacturer', 'model', 'body_type')
#
print("Hello World!")
# Load the Data
df.write \
    .mode("overwrite") \
    .option("header", "true") \
    .csv(r"s3a://batch-may-15-2026-v1/cars_data/derived_zone/")

job = Job(glueContext)
job.init(args['JOB_NAME'], args)
job.commit()