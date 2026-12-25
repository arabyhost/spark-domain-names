# Domain Names for Apache Spark

SQL functions for columns that hold links, email addresses and domain names.

```sql
SELECT names.registrable_domain(link) AS domain, count(*) AS visits
FROM visits
GROUP BY 1;
```

| link | registrable_domain(link) |
|---|---|
| `https://www.shop.example.co.uk/cart?id=7` | `example.co.uk` |
| `info@mail.example.com.eg` | `example.com.eg` |
| `https://arabyhost.github.io/tools/` | `arabyhost.github.io` |
| `https://متجر.مثال.السعودية/` | `مثال.السعودية` |
| `nothing here` | `NULL` |

Apache Spark has `parse_url`, which stops at `www.shop.example.co.uk`. Where the domain begins is not a matter of counting dots:
it takes the [Public Suffix List](https://publicsuffix.org/), which is in the jar.

## Add it to a session

There is one jar for Apache Spark 3.5 to 4.3, for Scala 2.12 and 2.13. It brings no other library with it.

```shell
spark-sql \
  --repositories https://jitpack.io \
  --packages com.github.arabyhost:spark-domain-names:v1.0.0 \
  --conf spark.sql.catalog.names=com.arabyhost.spark.DomainNamesCatalog
```

`pyspark`, `spark-shell` and `spark-submit` take the same three options. `names` is a catalog that holds nothing but these
functions, and you may give it another name. Without JitPack, download the jar from the
[releases](https://github.com/arabyhost/spark-domain-names/releases) and use `--jars`.

In Python:

```python
from pyspark.sql.functions import expr

visits.withColumn("domain", expr("names.registrable_domain(link)")).groupBy("domain").count()
```

Where you can add a jar but not change the settings of the session, register the functions one by one:

```python
spark.udf.registerJavaFunction("registrable_domain", "com.arabyhost.spark.udf.RegistrableDomain")
```

## Functions

Each takes one string. `NULL` gives `NULL`.

| Function | Gives |
|---|---|
| `domain_from(text)` | The whole name in a link or an email address, without `www.` |
| `registrable_domain(text)` | The domain under a public suffix: `example.co.uk`. Browsers call this the site |
| `registry_domain(text)` | The same, by the suffixes of registries only: `arabyhost.github.io` gives `github.io` |
| `public_suffix(text)` | The ending under which domains are registered: `co.uk`, `github.io` |
| `domain_ascii(text)` | The name as DNS keeps it: `مثال.com` gives `xn--mgbh0fb.com` |
| `domain_unicode(text)` | The name in its own letters: `xn--mgbh0fb.com` gives `مثال.com` |
| `domain_problem(text)` | What is wrong with a name, or `NULL` when nothing is: `" " is not allowed in a name` |
| `domain_arab_country(text)` | The Arab country whose ending the name has: `SA` for `.sa` and `.السعودية` |

The classes for `registerJavaFunction` are in `com.arabyhost.spark.udf`: `DomainFrom`, `RegistrableDomain`, `RegistryDomain`,
`PublicSuffix`, `DomainAscii`, `DomainUnicode`, `DomainProblem` and `DomainArabCountry`.

Good to know:

- **One form for every name.** Letters come back small, and in the alphabet they were written in. To count `مثال.com` and
  `xn--mgbh0fb.com` as one, put `names.domain_ascii(...)` around the function.
- **An ending that is not in the list** counts as one label, as the list itself says: `server.office.lan` gives `office.lan`.
- **IP addresses** give `NULL`.
- **The list is a copy.** Version 1.0.0 has the one of 23 December 2026. For today's, run `python3 tools/write_tables.py list`
  and `mvn package`.

## Tests

`mvn package` builds the jar and runs the tests: the cases of the Public Suffix List, 7,000 random names and links whose
answers come from Python, and queries inside Apache Spark, with and without generated code.
[The workflow](.github/workflows/test.yml) builds the jar once and runs the same classes in Apache Spark 3.5, 4.0, 4.1, 4.2
and 4.3, then in PySpark, and through Spark Connect for 4.1 and 4.3.

## Who makes this

[ArabyHost](https://arabyhost.com/en/), a web host and domain seller in Cairo. The [page of the
library](https://arabyhost.com/en/guides/apache-spark-domain-names/) has longer examples. The same rules for PostgreSQL are in [pg-domain-names](https://github.com/arabyhost/pg-domain-names).
The library is written and tested with the help of an AI assistant. Questions and faults: open an issue here.

MIT License. The Public Suffix List in the jar is under the Mozilla Public License 2.0.

Apache Spark, Spark and the Spark logo are trademarks of the [Apache Software Foundation](https://www.apache.org/), which has no
part in this project.
