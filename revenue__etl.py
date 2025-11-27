from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType
import pandas as pd

spark = SparkSession.builder.appName("ETL_Pipeline").getOrCreate()

orders_url = "https://raw.githubusercontent.com/ankitbansal6/namastesql_etl_datasets/refs/heads/main/ta/orders.csv"
products_url = "https://raw.githubusercontent.com/ankitbansal6/namastesql_etl_datasets/refs/heads/main/ta/products.csv"

# Use SparkFiles to download and read these GitHub CSVs in PySpark (spark.sparkContext.addFile + SparkFiles.get)
#extraction
orders_pdf=pd.read_csv(orders_url)
products_pdf=pd.read_csv(products_url)

orders_df=spark.createDataFrame(orders_pdf)
products_df=spark.createDataFrame(products_pdf)
#products_df.show()

#data cleaning
orders_df=orders_df.fillna({'quantity':1})
# orders_df.printSchema()
orders_df=orders_df.withColumn('quantity',F.col('quantity').cast(IntegerType()))
#orders_df.show()
# orders_df.printSchema()

#products_df=products_df.fillna({'category':'unknown'})
products_df=products_df.withColumn('category',F.regexp_replace('category',"NaN","unknown"))
# products_df.show()
# products_df.printSchema()

merged_df=orders_df.join(products_df,on='product_id', how='inner')
merged_df=merged_df.withColumn('revenue',F.col('quantity')*F.col('price'))

agg_df=(
	merged_df.groupBy('category')
	.agg(F.sum("revenue").alias('Total_revenue'))
	.orderBy(F.col("Total_revenue").desc()))

agg_df.show()



