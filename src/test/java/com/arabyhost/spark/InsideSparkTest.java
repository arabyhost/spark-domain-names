package com.arabyhost.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** The functions as somebody calls them: from SQL, in a session that knows nothing but the name of the catalog. */
class InsideSparkTest {
    private static SparkSession spark;

    @BeforeAll
    static void start() {
        spark = SparkSession.builder().master("local[2]").appName("spark-domain-names")
            .config("spark.sql.catalog.names", "com.arabyhost.spark.DomainNamesCatalog")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false")
            .getOrCreate();
        List<String> links = Arrays.asList("https://www.Example.co.uk/a", "sales@example.co.uk", "https://arabyhost.github.io/",
            "https://متجر.مثال.مصر/عن-الشركة", "nothing here", null);
        spark.createDataset(links, Encoders.STRING()).toDF("link").createOrReplaceTempView("visits");
    }

    @AfterAll
    static void stop() {
        spark.stop();
    }

    @Test
    void groupsVisitsByDomain() {
        assertEquals(Arrays.asList("[null,2]", "[arabyhost.github.io,1]", "[example.co.uk,2]", "[مثال.مصر,1]"),
            rows("SELECT names.registrable_domain(link) AS domain, count(*) FROM visits GROUP BY 1 ORDER BY 1"));
    }

    @Test
    void everyFunctionAnswers() {
        assertEquals(Arrays.asList("[example.co.uk,example.co.uk,github.io,co.uk,xn--mgbh0fb.com,مثال.com,\" \" is not allowed in a name,SA]"),
            rows("SELECT names.domain_from('http://www.example.co.uk/'), names.registrable_domain('a.b.example.co.uk'), "
                + "names.registry_domain('arabyhost.github.io'), names.public_suffix('example.co.uk'), names.domain_ascii('مثال.com'), "
                + "names.domain_unicode('xn--mgbh0fb.com'), names.domain_problem('my shop.com'), names.domain_arab_country('مثال.السعودية')"));
    }

    /** What https://arabyhost.com/en/guides/apache-spark-domain-names/ says. */
    @Test
    void theExamplesOfTheDocumentationAreRight() {
        String[][] table = {{"registrable_domain", "shop.example.co.uk", "example.co.uk"}, {"registrable_domain", "shop.example.com.eg", "example.com.eg"},
            {"registry_domain", "arabyhost.github.io", "github.io"}, {"public_suffix", "shop.example.co.uk", "co.uk"},
            {"public_suffix", "shop.example.com.eg", "com.eg"}, {"domain_from", "sales@www.example.com", "example.com"},
            {"domain_ascii", "مثال.com", "xn--mgbh0fb.com"}, {"domain_unicode", "xn--mgbh0fb.com", "مثال.com"},
            {"domain_problem", "my shop.com", "\" \" is not allowed in a name"}, {"domain_arab_country", "bank.com.eg", "EG"},
            {"registrable_domain", "server.office.lan", "office.lan"}, {"registrable_domain", "https://192.168.1.10/a", "null"}};
        for (String[] row : table) {
            assertEquals(Arrays.asList("[" + row[2] + "]"), rows("SELECT names." + row[0] + "('" + row[1] + "')"), row[0] + " " + row[1]);
        }
        spark.sql("SELECT * FROM VALUES ('https://www.example.com/a'), ('http://blog.example.com/'), ('https://example.net/') AS t (referrer)")
            .createOrReplaceTempView("clicks");
        spark.sql("SELECT * FROM VALUES ('One', 'info@mail.example.com'), ('Two', 'sales@example.org') AS t (name, email)")
            .createOrReplaceTempView("customers");
        assertEquals(Arrays.asList("[One,2]"), rows("SELECT c.name, count(*) AS visits FROM clicks AS v JOIN customers AS c "
            + "ON names.registrable_domain(v.referrer) = names.registrable_domain(c.email) GROUP BY c.name"));
        assertEquals(Arrays.asList("[xn--mgbh0fb.com]"), rows("SELECT DISTINCT names.domain_ascii(names.registrable_domain(link)) AS domain "
            + "FROM VALUES ('https://www.مثال.com/'), ('info@xn--mgbh0fb.com') AS t (link)"));
        assertEquals(Arrays.asList("[shop,there is no dot in it]"), rows("SELECT name, names.domain_problem(name) AS problem "
            + "FROM VALUES ('shop'), ('example.com') AS t (name) WHERE names.domain_problem(name) IS NOT NULL"));
        assertEquals(Arrays.asList("[null]"), rows("SELECT parse_url('sales@example.com', 'HOST')"));
    }

    /** With and without the code that Apache Spark generates, and on a table that is too big for one step. */
    @Test
    void givesTheSameAnswersInEveryWayOfRunning() {
        String sql = "SELECT count(DISTINCT names.registrable_domain(concat('https://www.shop', id % 1000, '.example.com.eg/', id))), "
            + "count(DISTINCT names.domain_from(concat('https://www.shop', id % 1000, '.example.com.eg/', id))) FROM range(0, 50000, 1, 4)";
        for (String generated : new String[] {"true", "false"}) {
            spark.conf().set("spark.sql.codegen.wholeStage", generated);
            spark.conf().set("spark.sql.codegen.factoryMode", generated.equals("true") ? "CODEGEN_ONLY" : "NO_CODEGEN");
            assertEquals(Arrays.asList("[1,1000]"), rows(sql), "generated code: " + generated);
        }
        spark.conf().unset("spark.sql.codegen.wholeStage");
        spark.conf().unset("spark.sql.codegen.factoryMode");
    }

    @Test
    void takesAColumnThatIsEmpty() {
        assertEquals(Arrays.asList("[null]"), rows("SELECT names.registrable_domain(NULL)"));
        assertEquals(Arrays.asList("[null]"), rows("SELECT names.registrable_domain(CAST(NULL AS STRING))"));
    }

    @Test
    void refusesWhatItCannotRead() {
        assertThrows(Exception.class, () -> rows("SELECT names.registrable_domain(5)"));
        assertThrows(Exception.class, () -> rows("SELECT names.registrable_domain('a.com', 'b.com')"));
        assertThrows(Exception.class, () -> rows("SELECT names.no_such_function('a.com')"));
        assertThrows(Exception.class, () -> rows("SELECT names.other.registrable_domain('a.com')"));
    }

    @Test
    void showsItsFunctions() {
        List<String> shown = rows("SHOW USER FUNCTIONS IN names");
        for (Rule rule : Rule.values()) {
            assertTrue(shown.stream().anyMatch(row -> row.contains(rule.sqlName())), rule.sqlName() + " in " + shown);
        }
    }

    @Test
    void worksAsAFunctionOfTheSession() {
        spark.udf().registerJava("registrable_domain", "com.arabyhost.spark.udf.RegistrableDomain", DataTypes.StringType);
        assertEquals(Arrays.asList("[example.com.eg]"), rows("SELECT registrable_domain('https://www.example.com.eg/')"));
    }

    private static List<String> rows(String sql) {
        Dataset<Row> answer = spark.sql(sql);
        return answer.collectAsList().stream().map(Row::toString).collect(Collectors.toList());
    }
}
