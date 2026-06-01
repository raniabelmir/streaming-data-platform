from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, to_timestamp
from pyspark.sql.types import *

# ─────────────────────────────────────────────
# SPARK SESSION
# Un seul catalog Nessie → warehouse = s3a://silver
# Bronze reste JSON brut, on ne le touche pas
# ─────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("bronze-to-silver") \
    .config("spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
            "org.projectnessie.spark.extensions.NessieSparkSessionExtensions") \
    .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog") \
    .config("spark.sql.catalog.iceberg.catalog-impl", "org.apache.iceberg.nessie.NessieCatalog") \
    .config("spark.sql.catalog.iceberg.uri", "http://nessie:19120/api/v1") \
    .config("spark.sql.catalog.iceberg.ref", "main") \
    .config("spark.sql.catalog.iceberg.warehouse", "s3a://silver/") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ─────────────────────────────────────────────
# SCHEMAS  (structure exacte du producer)
# ─────────────────────────────────────────────
schema_customers = StructType([
    StructField("customer_id",      StringType(),  True),
    StructField("nom",              StringType(),  True),
    StructField("email",            StringType(),  True),
    StructField("ville",            StringType(),  True),
    StructField("date_inscription", StringType(),  True),
])

schema_orders = StructType([
    StructField("order_id",    StringType(),  True),
    StructField("customer_id", StringType(),  True),
    StructField("store_id",    IntegerType(), True),
    StructField("order_date",  StringType(),  True),
])

schema_order_items = StructType([
    StructField("item_id",    StringType(),  True),
    StructField("order_id",   StringType(),  True),
    StructField("product_id", IntegerType(), True),
    StructField("quantite",   IntegerType(), True),
    StructField("prix_total", DoubleType(),  True),
])

schema_stores = StructType([
    StructField("store_id", IntegerType(), True),
    StructField("nom",      StringType(),  True),
    StructField("ville",    StringType(),  True),
])

schema_products = StructType([
    StructField("product_id", IntegerType(), True),
    StructField("nom",        StringType(),  True),
    StructField("categorie",  StringType(),  True),
    StructField("prix",       DoubleType(),  True),
])


# ─────────────────────────────────────────────
# CRÉER LES TABLES ICEBERG DANS SILVER
# (idempotent, exécuté une seule fois au démarrage)
# ─────────────────────────────────────────────

spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.silver")


spark.sql("""
    CREATE TABLE IF NOT EXISTS iceberg.silver.customers (
        customer_id      STRING,
        nom              STRING,
        email            STRING,
        ville            STRING,
        date_inscription DATE,
        ingested_at      TIMESTAMP
    ) USING iceberg PARTITIONED BY (ville)
""")

spark.sql("""
    CREATE TABLE IF NOT EXISTS iceberg.silver.orders (
        order_id     STRING,
        customer_id  STRING,
        store_id     INT,
        order_date   TIMESTAMP,
        ingested_at  TIMESTAMP
    ) USING iceberg PARTITIONED BY (days(order_date))
""")

spark.sql("""
    CREATE TABLE IF NOT EXISTS iceberg.silver.order_items (
        item_id      STRING,
        order_id     STRING,
        product_id   INT,
        quantite     INT,
        prix_total   DOUBLE,
        ingested_at  TIMESTAMP
    ) USING iceberg
""")

spark.sql("""
    CREATE TABLE IF NOT EXISTS iceberg.silver.stores (
        store_id    INT,
        nom         STRING,
        ville       STRING,
        ingested_at TIMESTAMP
    ) USING iceberg
""")

spark.sql("""
    CREATE TABLE IF NOT EXISTS iceberg.silver.products (
        product_id  INT,
        nom         STRING,
        categorie   STRING,
        prix        DOUBLE,
        ingested_at TIMESTAMP
    ) USING iceberg PARTITIONED BY (categorie)
""")


# ─────────────────────────────────────────────
# HELPER  —  lit JSON brut depuis bronze,
#            écrit Iceberg dans silver
# ─────────────────────────────────────────────
def stream_bronze_to_silver(topic, schema, silver_table, transform_fn=None):
    # NiFi écrit dans :  s3a://bronze/<topic>/yyyy/MM/dd/*.json
    bronze_path = f"s3a://bronze/{topic}/"

    df = spark.readStream \
        .schema(schema) \
        .option("recursiveFileLookup", "true") \
        .json(bronze_path)

    if transform_fn:
        df = transform_fn(df)

    df = df.withColumn("ingested_at", current_timestamp())

    checkpoint = f"s3a://silver/checkpoints/{topic.replace('.', '_')}"

    return df.writeStream \
        .format("iceberg") \
        .outputMode("append") \
        .trigger(processingTime="30 seconds") \
        .option("checkpointLocation", checkpoint) \
        .toTable(silver_table) 


# ─────────────────────────────────────────────
# TRANSFORMATIONS  (cast des types string → vrais types)
# ─────────────────────────────────────────────
def transform_customers(df):
    return df.withColumn("date_inscription", col("date_inscription").cast("date"))

def transform_orders(df):
    return df.withColumn("order_date", to_timestamp(col("order_date")))


# ─────────────────────────────────────────────
# LANCER LES STREAMS
# ─────────────────────────────────────────────
queries = [
    stream_bronze_to_silver("ecommerce.customers",   schema_customers,   "iceberg.silver.customers",   transform_customers),
    stream_bronze_to_silver("ecommerce.orders",      schema_orders,      "iceberg.silver.orders",      transform_orders),
    stream_bronze_to_silver("ecommerce.order_items", schema_order_items, "iceberg.silver.order_items"),
    stream_bronze_to_silver("ecommerce.stores",      schema_stores,      "iceberg.silver.stores"),
    stream_bronze_to_silver("ecommerce.products",    schema_products,    "iceberg.silver.products"),
]

print(f"✅ {len(queries)} streams actifs")

for q in queries:
    q.awaitTermination()