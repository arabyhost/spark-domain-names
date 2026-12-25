"""Installs the published version as the documentation says, from JitPack, and asks it one question."""
import sys

from pyspark.sql import SparkSession

spark = (SparkSession.builder.master("local[2]")
         .config("spark.jars.repositories", "https://jitpack.io")
         .config("spark.jars.packages", "com.github.arabyhost:spark-domain-names:" + sys.argv[1])
         .config("spark.sql.catalog.names", "com.arabyhost.spark.DomainNamesCatalog")
         .getOrCreate())
got = spark.sql("SELECT names.registrable_domain('https://shop.example.co.uk/cart') AS d").first()["d"]
assert got == "example.co.uk", got
print("Apache Spark", spark.version, "with", sys.argv[1], "from JitPack gives the right answer")
spark.stop()
