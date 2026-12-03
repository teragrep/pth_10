/*
 * Teragrep Data Processing Language (DPL) translator for Apache Spark (pth_10)
 * Copyright (C) 2019-2026 Suomen Kanuuna Oy
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 *
 *
 * Additional permission under GNU Affero General Public License version 3
 * section 7
 *
 * If you modify this Program, or any covered work, by linking or combining it
 * with other code, such other code is not for that reason alone subject to any
 * of the requirements of the GNU Affero GPL version 3 as long as this Program
 * is the same Program as licensed from Suomen Kanuuna Oy without any additional
 * modifications.
 *
 * Supplemented terms under GNU Affero General Public License version 3
 * section 7
 *
 * Origin of the software must be attributed to Suomen Kanuuna Oy. Any modified
 * versions must be marked as "Modified version of" The Program.
 *
 * Names of the licensors and authors may not be used for publicity purposes.
 *
 * No rights are granted for use of trade names, trademarks, or service marks
 * which are in The Program if any.
 *
 * Licensee must indemnify licensors and authors for any liability that these
 * contractual assumptions impose on licensors and authors.
 *
 * To the extent this program is licensed as part of the Commercial versions of
 * Teragrep, the applicable Commercial License may apply to this file if you as
 * a licensee so wish it.
 */
package com.teragrep.pth_10;

import com.teragrep.pth_10.ast.RootCause;
import com.teragrep.pth_10.ast.commands.evalstatement.UDFs.EvalArithmetic;
import com.teragrep.pth_10.ast.commands.evalstatement.UDFs.EvalOperation;
import com.teragrep.pth_03.antlr.DPLLexer;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.streaming.StreamingQueryException;
import org.apache.spark.sql.types.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.RoundingMode;
import java.text.DecimalFormat;
import java.text.NumberFormat;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class evalTest {

    private static final Logger LOGGER = LoggerFactory.getLogger(evalTest.class);

    private StreamingTestUtil streamingTestUtil;

    private static TimeZone originalTimeZone = null;

    @BeforeAll
    void setEnv() {
        this.streamingTestUtil = new StreamingTestUtil();
        this.streamingTestUtil.setEnv();
    }

    @BeforeEach
    void setUp() {
        this.streamingTestUtil.setUp();
    }

    @AfterAll
    void recoverTimeZone() {
        TimeZone.setDefault(originalTimeZone);
    }

    @AfterEach
    void tearDown() {
        this.streamingTestUtil.tearDown();
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalMultipleStatementsTest() {
        String q = "index=index_A | eval a = 1, b = 2";
        String testFile = "src/test/resources/eval_test_data1*.jsonl";

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.IntegerType, false, new MetadataBuilder().build()),
                    new StructField("b", DataTypes.IntegerType, false, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema

            List<String> listOfA = res
                    .select("a")
                    .distinct()
                    .collectAsList()
                    .stream()
                    .map(r -> r.getAs(0).toString())
                    .collect(Collectors.toList());
            List<String> listOfB = res
                    .select("b")
                    .distinct()
                    .collectAsList()
                    .stream()
                    .map(r -> r.getAs(0).toString())
                    .collect(Collectors.toList());

            Assertions.assertEquals(1, listOfA.size());
            Assertions.assertEquals("1", listOfA.get(0));
            Assertions.assertEquals(1, listOfB.size());
            Assertions.assertEquals("2", listOfB.get(0));
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalLenCatalystTest() {
        String q = "index=index_A | eval lenField = len(_raw)";
        String testFile = "src/test/resources/subsearchData*.jsonl"; // * to make the file into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("origin", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("lenField", DataTypes.IntegerType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema

            Dataset<Row> orderedDs = res.select("lenField").orderBy("lenField").distinct();
            List<Integer> lst = orderedDs
                    .collectAsList()
                    .stream()
                    .map(r -> r.getInt(0))
                    .sorted()
                    .collect(Collectors.toList());
            // we should get 3 distinct values
            Assertions.assertEquals(3, lst.size());
            // Compare values
            Assertions.assertEquals(158, lst.get(0));
            Assertions.assertEquals(187, lst.get(1));
            Assertions.assertEquals(210, lst.get(2));
        });
    }

    // Test upper(x) lower(x)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalUpperLowerCatalystTest() {
        String q = "index=index_A | eval a=upper(\"hello world\") | eval b=lower(\"HELLO WORLD\")";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, false, new MetadataBuilder().build()),
                    new StructField("b", DataTypes.StringType, false, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema

            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<String> lstA = resA.collectAsList().stream().map(r -> r.getString(0)).collect(Collectors.toList());

            // Get column 'b'
            Dataset<Row> resB = res.select("b").orderBy("b").distinct();
            List<String> lstB = resB.collectAsList().stream().map(r -> r.getString(0)).collect(Collectors.toList());

            Assertions.assertEquals("HELLO WORLD", lstA.get(0));
            Assertions.assertEquals("hello world", lstB.get(0));
        });
    }

    // test eval method urldecode()
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalUrldecodeCatalystTest() {
        String q = "index=index_A | eval a=urldecode(\"http%3A%2F%2Fwww.example.com%2Fdownload%3Fr%3Dlatest\") | eval b=urldecode(\"https%3A%2F%2Fwww.longer-domain-here.example.com%2Fapi%2Fv1%2FgetData%3Fmode%3Dall%26type%3Dupdate%26random%3Dtrue\")";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("b", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema

            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<String> lstA = resA.collectAsList().stream().map(r -> r.getString(0)).collect(Collectors.toList());

            // Get column 'b'
            Dataset<Row> resB = res.select("b").orderBy("b").distinct();
            List<String> lstB = resB.collectAsList().stream().map(r -> r.getString(0)).collect(Collectors.toList());

            Assertions.assertEquals("http://www.example.com/download?r=latest", lstA.get(0));
            Assertions
                    .assertEquals(
                            "https://www.longer-domain-here.example.com/api/v1/getData?mode=all&type=update&random=true",
                            lstB.get(0)
                    );
        });
    }

    // test ltrim() rtrim() trim()
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalTrimCatalystTest() {
        String q = "index=index_A | eval a=ltrim(\" \t aabbccdd \") | eval b=ltrim(\"  zZaabcdzz \",\" zZ\") "
                + "| eval c=rtrim(\"\t abcd  \t\") | eval d=rtrim(\" AbcDeF g\",\"F g\") | eval e=trim(\"\tabcd\t\") | eval f=trim(\"\t zzabcdzz \t\",\"\t zz\")";
        String testFile = "src/test/resources/eval_test_data1*.jsonl";

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, false, new MetadataBuilder().build()),
                    new StructField("b", DataTypes.StringType, false, new MetadataBuilder().build()),
                    new StructField("c", DataTypes.StringType, false, new MetadataBuilder().build()),
                    new StructField("d", DataTypes.StringType, false, new MetadataBuilder().build()),
                    new StructField("e", DataTypes.StringType, false, new MetadataBuilder().build()),
                    new StructField("f", DataTypes.StringType, false, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // ltrim()
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<String> lstA = resA.collectAsList().stream().map(r -> r.getString(0)).collect(Collectors.toList());

            // Get column 'b'
            Dataset<Row> resB = res.select("b").orderBy("b").distinct();
            List<String> lstB = resB.collectAsList().stream().map(r -> r.getString(0)).collect(Collectors.toList());

            // rtrim()
            // Get column 'c'
            Dataset<Row> resC = res.select("c").orderBy("c").distinct();
            List<String> lstC = resC.collectAsList().stream().map(r -> r.getString(0)).collect(Collectors.toList());

            // Get column 'd'
            Dataset<Row> resD = res.select("d").orderBy("d").distinct();
            List<String> lstD = resD.collectAsList().stream().map(r -> r.getString(0)).collect(Collectors.toList());

            // trim()
            // Get column 'e'
            Dataset<Row> resE = res.select("e").orderBy("e").distinct();
            List<String> lstE = resE.collectAsList().stream().map(r -> r.getString(0)).collect(Collectors.toList());

            // Get column 'f'
            Dataset<Row> resF = res.select("f").orderBy("f").distinct();
            List<String> lstF = resF.collectAsList().stream().map(r -> r.getString(0)).collect(Collectors.toList());

            // ltrim()
            Assertions.assertEquals("aabbccdd ", lstA.get(0));
            Assertions.assertEquals("aabcdzz ", lstB.get(0));

            // rtrim()
            Assertions.assertEquals("\t abcd", lstC.get(0));
            Assertions.assertEquals(" AbcDe", lstD.get(0));

            // trim()
            Assertions.assertEquals("abcd", lstE.get(0));
            Assertions.assertEquals("abcd", lstF.get(0));
        });
    }

    // Test eval method replace(x,y,z)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalReplaceCatalystTest() {
        String q = "index=index_A | eval a=replace(\"Hello world\", \"He\", \"Ha\") | eval b=replace(a, \"world\", \"welt\")";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, false, new MetadataBuilder().build()),
                    new StructField("b", DataTypes.StringType, false, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<String> lstA = resA.collectAsList().stream().map(r -> r.getString(0)).collect(Collectors.toList());

            // Get column 'b'
            Dataset<Row> resB = res.select("b").orderBy("b").distinct();
            List<String> lstB = resB.collectAsList().stream().map(r -> r.getString(0)).collect(Collectors.toList());

            Assertions.assertEquals("Hallo world", lstA.get(0));
            Assertions.assertEquals("Hallo welt", lstB.get(0));
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalSubstringCatalystTest() {
        String q = "index=index_A | eval str = substr(_raw,1,14)";
        String testFile = "src/test/resources/subsearchData*.jsonl";

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("origin", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("str", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            //  Get only distinct lenField and sort it by value
            Dataset<Row> orderedDs = res.select("str").orderBy("str").distinct();
            List<Row> lst = orderedDs.collectAsList();
            // we should get 1 distinct values
            Assertions.assertEquals(1, lst.size());
            // Compare values
            Assertions.assertEquals("127.0.0.123:45", lst.get(0).getString(0));
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalSubstringNoLengthParamCatalystTest() {
        String q = "index=index_A | eval str = substr(_raw,185)";
        String testFile = "src/test/resources/subsearchData*.jsonl";

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("origin", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("str", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            //  Get only distinct lenField and sort it by value
            Dataset<Row> orderedDs = res.select("str").orderBy("str").distinct();
            List<String> lst = orderedDs
                    .collectAsList()
                    .stream()
                    .map(r -> r.getString(0))
                    .sorted()
                    .collect(Collectors.toList());
            // we should get 3 distinct values
            Assertions.assertEquals(3, lst.size());
            // Compare values
            Assertions.assertEquals("", lst.get(0));
            Assertions.assertEquals("com", lst.get(1));
            Assertions.assertEquals("com cOmPuter02.example.com", lst.get(2));
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalSubstrCorrectlyTakesAStringLiteral() {
        String q = "index=index_A | eval n=substr(\"string\", 1, 3)";
        String testFile = "src/test/resources/eval_test_data1*jsonl";

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            Row row = res.collectAsList().get(0);
            Assertions.assertEquals("str", row.getString(row.fieldIndex("n")), "Should take the literal as a string");
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalSubstrCorrectlyTakesAStringLiteralWithoutLengthParam() {
        String q = "index=index_A | eval n=substr(\"string\", -3)";
        String testFile = "src/test/resources/eval_test_data1*jsonl";

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            Row row = res.collectAsList().get(0);
            Assertions.assertEquals("ing", row.getString(row.fieldIndex("n")), "Should take the literal as a string");
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalSubstrCanBeUsedWithPlus() {
        String q = "index=index_A | eval n=substr(\"string\", 1, 3) + substr(\"string\", -3)";
        String testFile = "src/test/resources/eval_test_data1*jsonl";

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            Row row = res.collectAsList().get(0);
            Assertions.assertEquals("string", row.getString(row.fieldIndex("n")), "Should concatenate both parts");
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalSubstrCorrectlyTakesColumnValues() {
        String q = "index=index_A | eval n=substr(host, 9, 2)";
        String testFile = "src/test/resources/eval_test_data1*jsonl";

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            List<String> values = res
                    .select("n")
                    .distinct()
                    .orderBy("n")
                    .collectAsList()
                    .stream()
                    .map(r -> r.getString(0))
                    .collect(Collectors.toList());

            List<Object> expectedList = Arrays.asList("01", "02", "03", "04", "05", "06", "07");
            Assertions.assertEquals(19, res.count(), "Should keep every row");
            Assertions.assertEquals(expectedList, values, "Should take the two digits of each host name");
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalIfCatalystTest() {
        String q = "index=index_A | eval val2=if((false() OR true()),\"a\", \"b\")";
        String testFile = "src/test/resources/subsearchData*.jsonl";

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("origin", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("val2", DataTypes.createArrayType(DataTypes.StringType, true), true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            //  Get only distinct val2 and sort it by value
            Dataset<Row> orderedDs = res.select("val2").orderBy("val2").distinct();

            List<Row> lst = orderedDs.collectAsList();
            // we should get 1 distinct values
            Assertions.assertEquals(1, lst.size());
            // Compare values
            Assertions.assertEquals(Collections.singletonList("a"), lst.get(0).getList(0));
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalIfMultiValueCatalystTest() {
        String q = "index=index_A | eval mvf=mvappend(\"\") |eval val2=if(mvf==\"\",\"t\",\"f\"))";
        String testFile = "src/test/resources/subsearchData*.jsonl";

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("origin", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("mvf", DataTypes.createArrayType(DataTypes.StringType, false), false, new MetadataBuilder().build()), new StructField("val2", DataTypes.createArrayType(DataTypes.StringType, true), true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema

            //  Get only distinct val2 and sort it by value
            Dataset<Row> orderedDs = res.select("val2").orderBy("val2").distinct();
            List<Row> lst = orderedDs.collectAsList();
            // we should get 1 distinct values
            Assertions.assertEquals(1, lst.size());
            // Compare values
            Assertions.assertEquals(Collections.singletonList("t"), lst.get(0).getList(0));
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalIfMultiValueAsResultCatalystTest() {
        String q = "index=index_A | eval mvf=mvappend(\"\") |eval val2=if(mvf==\"\",mvappend(\"tr\",\"ue\"),\"f\"))";
        String testFile = "src/test/resources/subsearchData*.jsonl";

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("origin", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("mvf", DataTypes.createArrayType(DataTypes.StringType, false), false, new MetadataBuilder().build()), new StructField("val2", DataTypes.createArrayType(DataTypes.StringType, true), true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema

            //  Get only distinct val2 and sort it by value
            Dataset<Row> orderedDs = res.select("val2").orderBy("val2").distinct();
            List<Row> lst = orderedDs.collectAsList();
            // we should get 1 distinct values
            Assertions.assertEquals(1, lst.size());
            // Compare values
            Assertions.assertEquals(Arrays.asList("tr", "ue"), lst.get(0).getList(0));
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalIfSubstrCatalystTest() {
        String q = "index=index_A | eval val2=if( 1 < 2  , substr(_raw,165,100) , \"b\")";
        String testFile = "src/test/resources/subsearchData*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("origin", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("val2", DataTypes.createArrayType(DataTypes.StringType, true), true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema

            Dataset<Row> orderedDs = res.select("val2").orderBy("val2").distinct();
            List<String> lst = orderedDs
                    .collectAsList()
                    .stream()
                    .map(r -> r.getList(0).get(0).toString())
                    .sorted()
                    .collect(Collectors.toList());
            // we should get 5 distinct values
            Assertions.assertEquals(5, lst.size());

            // Compare values
            Assertions.assertEquals("", lst.get(0));
            Assertions.assertEquals(" computer01.example.com", lst.get(1));
            Assertions.assertEquals(" computer01.example.com cOmPuter02.example.com", lst.get(2));
            Assertions.assertEquals(" computer02.example.com", lst.get(3));
            Assertions.assertEquals(" computer03.example.com", lst.get(4));

        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalIfLenTest() {
        String q = "index=index_A | eval a=if(substr(_raw,0,11)=\"127.0.0.123\",len( _raw),0)";
        String testFile = "src/test/resources/subsearchData*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("origin", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.createArrayType(DataTypes.StringType, true), true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema

            //  Get only distinct field and sort it by value
            Dataset<Row> orderedDs = res.select("a").orderBy("a").distinct();
            List<String> lst = orderedDs
                    .collectAsList()
                    .stream()
                    .map(r -> r.getList(0).get(0).toString())
                    .sorted()
                    .collect(Collectors.toList());

            // check result count
            Assertions.assertEquals(3, lst.size()); // column a has 3 different values, as the data has 3 different lengths of _raw values
            // Compare values
            Assertions.assertEquals("158", lst.get(0));
            Assertions.assertEquals("187", lst.get(1));
            Assertions.assertEquals("210", lst.get(2));
        });
    }

    // Test eval function null()
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalNullCatalystTest() {
        String q = "index=index_A | eval a=null()";
        String testFile = "src/test/resources/subsearchData*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("origin", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get only distinct field 'a' and sort it by value
            Dataset<Row> orderedDs = res.select("a").orderBy("a").distinct();
            List<Row> lst = orderedDs.collectAsList();
            // we should get 1 distinct values (all should be null)
            Assertions.assertEquals(1, lst.size());
            // Compare values (is it null?)
            Assertions.assertEquals(this.streamingTestUtil.getCtx().nullValue.value(), lst.get(0).get(0));
        });
    }

    // Test eval function pow()
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalPowCatalystTest() {
        String q = "index=index_A | eval a=pow(offset,2)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a' and order it by the values
            Dataset<Row> resA = res.select("a").orderBy("a");
            List<Double> lst = resA.collectAsList().stream().map(r -> r.getDouble(0)).collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, lst.size());
            // Compare values to expected
            List<Double> expectedLst = Arrays
                    .asList(
                            1.0, 1.0, 1.0, 1.0, 4.0, 9.0, 16.0, 25.0, 36.0, 49.0, 64.0, 81.0, 100.0, 121.0, 144.0,
                            169.0, 196.0, 225.0, 256.0
                    );

            Assertions.assertEquals(expectedLst, lst);
        });
    }

    // Test eval function nullif()
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalNullifCatalystTest() {
        String q = "index=index_A | eval a=nullif(offset,_raw)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a' and order by values
            Dataset<Row> resA = res.select("a").orderBy("a");
            List<String> lst = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getAs(0).toString())
                    .collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, lst.size());
            // Compare values to expected
            List<String> expectedLst = Arrays
                    .asList(
                            "1", "1", "1", "1", "10", "11", "12", "13", "14", "15", "16", "2", "3", "4", "5", "6", "7",
                            "8", "9"
                    );

            Assertions.assertEquals(expectedLst, lst);
        });
    }

    // Test eval function abs()
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalAbsCatalystTest() {
        String q = "index=index_A | eval a=abs(offset)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.LongType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a' and order it by values
            Dataset<Row> resA = res.select("a").orderBy("a");
            List<Long> lst = resA.collectAsList().stream().map(r -> r.getLong(0)).collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, lst.size());
            // Compare values to expected
            List<Long> expectedLst = Arrays
                    .asList(1L, 1L, 1L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L, 11L, 12L, 13L, 14L, 15L, 16L);

            Assertions.assertEquals(expectedLst, lst);
        });
    }

    // Test eval method ceiling(x)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalCeilingCatalystTest() {
        String q = "index=index_A | eval a=ceiling(offset+0.5)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.LongType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a' and order by values
            final Dataset<Row> resA = res.select("a").orderBy("a");
            final List<Long> lst = resA.collectAsList().stream().map(r -> r.getLong(0)).collect(Collectors.toList());

            // Get column 'offset' and order by values
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> srcLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());
            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, lst.size());
            // Compare values to expected
            final List<Long> expectedLst = new ArrayList<>();

            int expectedLoops = 0;
            for (Long val : srcLst) {
                Double v = Math.ceil(val.doubleValue() + 0.5d);
                expectedLst.add(v.longValue());
                expectedLoops++;
            }
            Assertions.assertEquals(19, expectedLoops);
            Assertions.assertEquals(expectedLst, lst);
        });
    }

    // Test eval method exp(x)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalExpCatalystTest() {
        String q = "index=index_A | eval a=exp(offset)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a' and order by values
            final Dataset<Row> resA = res.select("a").orderBy("a");
            final List<Double> lst = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());

            // Get column 'offset' and order by values
            final Dataset<Row> resOffset = res.select("offset").orderBy("a");
            final List<Long> srcLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());
            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, srcLst.size());
            Assertions.assertEquals(19, lst.size());
            // Compare values to expected
            int i = 0;

            for (Long val : srcLst) {
                Double vExp = Math.exp(val.doubleValue());
                Double vGot = lst.get(i++);
                String expectedVal = vExp.toString().substring(0, 10);
                String actualVal = vGot.toString().substring(0, 10);
                Assertions.assertEquals(expectedVal, actualVal);
            }
            Assertions.assertEquals(19, i, "Should execute 19 loops");
        });
    }

    // Test eval method floor(x)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalFloorCatalystTest() {
        String q = "index=index_A | eval a=floor(offset+0.5)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.LongType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a' and order by value
            final Dataset<Row> resA = res.select("a").orderBy("a");
            final List<Long> lst = resA.collectAsList().stream().map(r -> r.getLong(0)).collect(Collectors.toList());

            // Get column 'offset' and order by value
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> srcLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());
            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, lst.size());
            Assertions.assertEquals(19, srcLst.size());
            // Compare values to expected
            final List<Long> expectedLst = new ArrayList<>();

            int expectedLoops = 0;
            for (Long val : srcLst) {
                Double v = Math.floor(val.doubleValue() + 0.5d);
                expectedLst.add(v.longValue());
                expectedLoops++;
            }
            Assertions.assertEquals(19, expectedLoops, "Should execute 19 loops");
            Assertions.assertEquals(expectedLst, lst);
        });
    }

    // Test eval method ln(x)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalLnCatalystTest() {
        String q = "index=index_A | eval a=ln(offset)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl";

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a' and order by values
            final Dataset<Row> resA = res.select("a").orderBy("a");
            final List<Double> lst = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());

            // Get column 'offset' and order by values
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> srcLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());
            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, lst.size());
            Assertions.assertEquals(19, srcLst.size());
            // Compare values to expected
            int i = 0;

            for (Long val : srcLst) {
                Double vExp = Math.log(val.doubleValue());
                Double vReal = lst.get(i++);
                String expectedVal = vExp.toString().substring(0, Math.min(vExp.toString().length(), 10));
                String actualVal = vReal.toString().substring(0, Math.min(vReal.toString().length(), 10));
                Assertions.assertEquals(expectedVal, actualVal);
            }
            Assertions.assertEquals(19, i, "Should execute 19 loops");
        });
    }

    // Test eval method log(x,y)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalLogCatalystTest() {
        String q = "index=index_A | eval a=log(offset, 10)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to  make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // for rounding since there are small deviations between spark log10 and java log10
            final DecimalFormat df = new DecimalFormat("0.00000000");

            // Get column 'a' and order by value
            final Dataset<Row> resA = res.select("a").orderBy("a");
            final List<Double> lst = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());

            // Get column 'offset' and order by value
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> srcLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());
            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, lst.size());
            Assertions.assertEquals(19, srcLst.size());
            // Compare values to expected
            final List<Double> expectedLst = new ArrayList<>();

            // Round both column 'a' contents and the expected, as spark log10 and java log10
            // return slightly different values. Making sure it is within margin of error.
            int executedLoops = 0;
            for (int i = 0; i < lst.size(); i++) {
                Double v = lst.get(i);
                v = Double.valueOf(df.format(v));
                lst.set(i, v);
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops, "Should execute 19 loops");

            // Calculate java log10 and round to 8 decimal precision,
            // and compare to spark log10 rounded to 8 decimals.
            int executedLoops2 = 0;
            for (Long val : srcLst) {
                Double v = Math.log10(val.doubleValue());
                expectedLst.add(Double.valueOf(df.format(v)));
                executedLoops2++;
            }
            Assertions.assertEquals(19, executedLoops2, "Should execute 19 loops");
            Assertions.assertEquals(expectedLst, lst);
        });
    }

    // Test eval method log(x,y)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalLogWithoutBaseParamCatalystTest() {
        String q = "index=index_A | eval a=log(offset)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to  make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // for rounding since there are small deviations between spark log10 and java log10
            final DecimalFormat df = new DecimalFormat("0.00000000");

            // Get column 'a', which is the column of the result, and order by value
            final Dataset<Row> resA = res.select("a").orderBy("a");
            final List<Double> lst = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());

            // Get column 'offset', which is the column used as log() function input, and order by value
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> srcLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            // we should get the same amount of values back as we put in (log input param -> log output)
            Assertions.assertEquals(19, lst.size());
            Assertions.assertEquals(19, srcLst.size());

            // Compare values to expected
            final List<Double> expectedLst = new ArrayList<>();
            // Round both column 'a' contents and the expected, as spark log10 and java log10
            // return slightly different values. Making sure it is within margin of error.
            int executedLoops = 0;
            for (int i = 0; i < lst.size(); i++) {
                // Get double value from log() input number
                Double v = lst.get(i);
                // Round to 8 decimal precision
                v = Double.valueOf(df.format(v));
                // add to list
                lst.set(i, v);
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops, "Should execute 19 loops");

            // Calculate java log10 and round to 8 decimal precision,
            // and compare to spark log10 rounded to 8 decimals.
            int executedLoops2 = 0;
            for (Long val : srcLst) {
                Double v = Math.log10(val.doubleValue());
                expectedLst.add(Double.valueOf(df.format(v)));
                executedLoops2++;
            }
            Assertions.assertEquals(19, executedLoops2, "Should execute 19 loops");
            Assertions.assertEquals(expectedLst, lst);
        });
    }

    // Test random()
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalRandomCatalystTest() {
        String q = "index=index_A | eval a=random()";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.IntegerType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<Integer> lst = resA.collectAsList().stream().map(r -> r.getInt(0)).collect(Collectors.toList());

            // Check that random() produced a result within set limits
            Assertions.assertTrue(lst.get(0) <= Math.pow(2d, 31d) - 1);
            Assertions.assertTrue(lst.get(0) >= 0);
        });
    }

    // Test eval method pi()
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalPiCatalystTest() {
        String q = "index=index_A | eval a=pi()";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, false, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<Double> lst = resA.collectAsList().stream().map(r -> r.getDouble(0)).collect(Collectors.toList());

            // expect PI with 11 decimals precision
            final NumberFormat numberFormat = NumberFormat.getNumberInstance();
            numberFormat.setMaximumFractionDigits(11);
            numberFormat.setRoundingMode(RoundingMode.DOWN);
            final double expectedPi = Double.parseDouble(numberFormat.format(Math.PI));
            Assertions.assertEquals(expectedPi, lst.get(0));
        });
    }

    // Test eval method round(x,y)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalRoundCatalystTest() {
        String q = "index=index_A | eval a=round(1.545) | eval b=round(5.7432, 3)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build()),
                    new StructField("b", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<Double> lstA = resA.collectAsList().stream().map(r -> r.getDouble(0)).collect(Collectors.toList());

            // Get column 'b'
            Dataset<Row> resB = res.select("b").orderBy("b").distinct();
            List<Double> lstB = resB.collectAsList().stream().map(r -> r.getDouble(0)).collect(Collectors.toList());

            Assertions.assertEquals(2d, lstA.get(0));
            Assertions.assertEquals(5.743d, lstB.get(0));
        });
    }

    // Test eval method sigfig(x)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalSigfigCatalystTest() {
        String q = "index=index_A | eval a=sigfig(1.00 * 1111) | eval b=sigfig(offset - 1.100) | eval c=sigfig(offset * 1.234) | eval d=sigfig(offset / 3.245)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build()),
                    new StructField("b", DataTypes.DoubleType, true, new MetadataBuilder().build()),
                    new StructField("c", DataTypes.DoubleType, true, new MetadataBuilder().build()),
                    new StructField("d", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema

            // Get column 'a'
            final Dataset<Row> resA = res.select("a");
            final List<Double> lstA = resA
                    .distinct()
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());

            // Get column 'b'
            final Dataset<Row> resB = res.select("b").orderBy("offset");
            final List<Double> lstB = resB
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());

            // Get column 'c'
            final Dataset<Row> resC = res.select("c").orderBy("offset");
            final List<Double> lstC = resC
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());

            // Get column 'd'
            final Dataset<Row> resD = res.select("d").orderBy("offset");
            final List<Double> lstD = resD
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());

            final List<Double> expectedListB = Arrays
                    .asList(
                            -0.1, -0.1, -0.1, -0.1, 0.9, 1.9, 2.9, 3.9, 4.9, 5.9, 6.9, 7.9, 8.9, 9.9, 10.9, 11.9, 12.9,
                            13.9, 14.9
                    );
            final List<Double> expectedListC = Arrays
                    .asList(
                            1.0, 1.0, 1.0, 1.0, 2.0, 4.0, 5.0, 6.0, 7.0, 9.0, 10.0, 10.0, 12.0, 14.0, 15.0, 16.0, 17.0,
                            19.0, 20.0
                    );
            final List<Double> expectedListD = Arrays
                    .asList(
                            0.3, 0.3, 0.3, 0.3, 0.6, 0.9, 1.0, 2.0, 2.0, 2.0, 2.0, 3.0, 3.1, 3.4, 3.7, 4.0, 4.3, 4.6,
                            4.9
                    );

            Assertions.assertEquals(19, resA.count());
            Assertions.assertEquals(1, lstA.size());
            Assertions.assertEquals(19, lstB.size());
            Assertions.assertEquals(19, lstC.size());
            Assertions.assertEquals(19, lstD.size());

            Assertions.assertEquals(1110d, lstA.get(0));
            Assertions.assertEquals(expectedListB, lstB);
            Assertions.assertEquals(expectedListC, lstC);
            Assertions.assertEquals(expectedListD, lstD);
        });
    }

    // Test eval method sqrt(x)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalSqrtCatalystTest() {
        String q = "index=index_A | eval a=sqrt(offset)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a' and order by values
            final Dataset<Row> resA = res.select("a").orderBy("a");
            final List<Double> lst = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());
            Assertions.assertEquals(19, lst.size());

            // Get col offset and order by values
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> srcLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());
            Assertions.assertEquals(19, srcLst.size());

            // Assert
            int executedLoops = 0;
            for (int i = 0; i < srcLst.size(); i++) {
                Assertions.assertEquals(Math.sqrt(srcLst.get(i)), lst.get(i));
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalSumTest() {
        String q = "index=index_A | eval a=sum(offset, 1, 3)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.LongType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema

            // Get column 'a' and order by values
            final Dataset<Row> resA = res.select("a").orderBy("a");
            final List<Long> lst = resA.collectAsList().stream().map(r -> r.getLong(0)).collect(Collectors.toList());
            Assertions.assertEquals(19, lst.size());

            // Get col offset and order by values
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> srcLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());
            Assertions.assertEquals(19, srcLst.size());

            // Assert
            Assertions.assertEquals(19, srcLst.size());
            int loopsExecuted = 0;
            for (int i = 0; i < srcLst.size(); i++) {
                loopsExecuted++;
                Assertions.assertEquals(srcLst.get(i) + 1 + 3, lst.get(i));
            }
            Assertions.assertEquals(19, loopsExecuted);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalSumWithStringsTest() { // should use the string in the sum if it is numerical, ignore otherwise
        String q = "index=index_A | eval a=sum(\"foo\", offset, \"2\", index)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema

            // Get column 'a' and order by values
            final Dataset<Row> resA = res.select("a").orderBy("a");
            final List<Double> lst = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());
            Assertions.assertEquals(19, lst.size());

            // Get col offset and order by values
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> srcLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());
            Assertions.assertEquals(19, srcLst.size());

            // Assert
            Assertions.assertEquals(19, srcLst.size());
            int loopsExecuted = 0;
            for (int i = 0; i < srcLst.size(); i++) {
                loopsExecuted++;
                Assertions.assertEquals(srcLst.get(i) + 2, lst.get(i));
            }
            Assertions.assertEquals(19, loopsExecuted);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalSumWithDoubleTest() {
        String q = "index=index_A | eval a=sum(offset, 2.6, 3.5)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema

            // Get column 'a' and order by values
            final Dataset<Row> resA = res.select("a").orderBy("a");
            final List<Double> lst = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());

            // Get col offset and order by values
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> srcLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            // Assert
            Assertions.assertEquals(19, lst.size());
            Assertions.assertEquals(19, srcLst.size());
            int loopsExecuted = 0;
            for (int i = 0; i < srcLst.size(); i++) {
                loopsExecuted++;
                Assertions.assertEquals(srcLst.get(i) + 2.6 + 3.5, lst.get(i));
            }
            Assertions.assertEquals(19, loopsExecuted);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalSumWithArithmeticalOperation() {
        String q = "index=index_A | eval a=sum(offset, 2 + 5)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema

            // Get column 'a' and order by values
            final Dataset<Row> resA = res.select("a").orderBy("a");
            final List<Double> lst = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());
            Assertions.assertEquals(19, lst.size());

            // Get col offset and order by values
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> srcLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            // Assert
            Assertions.assertEquals(19, lst.size());
            Assertions.assertEquals(19, srcLst.size());
            int loopsExecuted = 0;
            for (int i = 0; i < srcLst.size(); i++) {
                loopsExecuted++;
                Assertions.assertEquals(srcLst.get(i) + 2 + 5, lst.get(i));
            }
            Assertions.assertEquals(19, loopsExecuted);
        });
    }

    // Test eval concat ab+cd
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalConcatCatalystTest() {
        String q = "index=index_A | eval a=\"ab\"+\"cd\"";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<String> lst = resA.collectAsList().stream().map(r -> r.getString(0)).collect(Collectors.toList());

            // we should get 1
            Assertions.assertEquals(1, lst.size());
            // Compare values to expected
            Assertions.assertEquals("abcd", lst.get(0));
        });
    }

    // Test eval plus
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalPlusCatalystTest() {
        String q = "index=index_A | eval a=0.1+1.4";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<String> lst = resA.collectAsList().stream().map(r -> r.getString(0)).collect(Collectors.toList());

            // we should get 1
            Assertions.assertEquals(1, lst.size());
            // Compare values to expected
            Assertions.assertEquals(1.5d, Double.parseDouble(lst.get(0)));
        });
    }

    // Test eval minus
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalMinusCatalystTest() {
        String q = "index=index_A | eval a = offset - 1";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a' and order by offset
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            // Get column 'offset' and order by value
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");

            final List<String> lst = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getString(0))
                    .collect(Collectors.toList());
            final List<Long> lstOffset = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            // we should get 19
            Assertions.assertEquals(19, lst.size());
            Assertions.assertEquals(19, lstOffset.size());
            // Compare values to expected
            int executedLoops = 0;
            for (int i = 0; i < lst.size(); i++) {
                Assertions.assertEquals(lstOffset.get(i) - 1, Double.parseDouble(lst.get(i)));
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops);
        });
    }

    // Test eval multiply
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalMultiplyCatalystTest() {
        String q = "index=index_A | eval a = offset * offset";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a' and order by offset
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            // Get column 'offset' and order by value
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");

            final List<String> lst = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getString(0))
                    .collect(Collectors.toList());
            final List<Long> lstOffset = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            // we should get 19
            Assertions.assertEquals(19, lst.size());
            Assertions.assertEquals(19, lstOffset.size());
            // Compare values to expected
            int executedLoops = 0;
            for (int i = 0; i < lst.size(); i++) {
                Assertions.assertEquals(lstOffset.get(i) * lstOffset.get(i), Long.parseLong(lst.get(i)));
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops);
        });
    }

    // Test eval divide
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalDivideCatalystTest() {
        String q = "index=index_A | eval a = offset / offset";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a' and order by offset
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            // Get column 'offset' and order by value
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");

            final List<String> lst = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getString(0))
                    .collect(Collectors.toList());
            final List<Long> lstOffset = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            // we should get 19
            Assertions.assertEquals(19, lst.size());
            Assertions.assertEquals(19, lstOffset.size());
            // Compare values to expected
            int executedLoops = 0;
            for (int i = 0; i < lst.size(); i++) {
                Assertions
                        .assertEquals((double) lstOffset.get(i) / (double) lstOffset.get(i), Double.parseDouble(lst.get(i)));
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops);
        });
    }

    // Test eval mod (%)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalModCatalystTest() {
        String q = "index=index_A | eval a = offset % 2";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a' and order by offset
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            // Get column 'offset' and order by value
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");

            final List<String> lst = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getString(0))
                    .collect(Collectors.toList());
            final List<Long> lstOffset = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            // we should get 19
            Assertions.assertEquals(19, lst.size());
            Assertions.assertEquals(19, lstOffset.size());
            // Compare values to expected
            int executedLoops = 0;
            for (int i = 0; i < lst.size(); i++) {
                Assertions.assertEquals(lstOffset.get(i) % 2, Double.parseDouble(lst.get(i)));
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops);
        });
    }

    // Test cryptographic functions: md5, sha1, sha256, sha512
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalCryptographicCatalystTest() {
        String q = "index=index_A | eval md5=md5(_raw) | eval sha1=sha1(_raw) | eval sha256=sha256(_raw) | eval sha512=sha512(_raw)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("md5", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sha1", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sha256", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sha512", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column '_raw'
            Dataset<Row> resRaw = res.select("_raw").orderBy("offset");
            List<String> lstRaw = resRaw.collectAsList().stream().map(r -> r.getString(0)).collect(Collectors.toList());

            // Get column 'md5'
            Dataset<Row> resmd5 = res.select("md5").orderBy("offset");
            List<String> lstMd5 = resmd5.collectAsList().stream().map(r -> r.getString(0)).collect(Collectors.toList());

            // Get column 'sha1'
            Dataset<Row> ress1 = res.select("sha1").orderBy("offset");
            List<String> lstS1 = ress1.collectAsList().stream().map(r -> r.getString(0)).collect(Collectors.toList());

            // Get column 'sha256'
            Dataset<Row> ress256 = res.select("sha256").orderBy("offset");
            List<String> lstS256 = ress256
                    .collectAsList()
                    .stream()
                    .map(r -> r.getString(0))
                    .collect(Collectors.toList());

            // Get column 'sha512'
            Dataset<Row> ress512 = res.select("sha512").orderBy("offset");
            List<String> lstS512 = ress512
                    .collectAsList()
                    .stream()
                    .map(r -> r.getString(0))
                    .collect(Collectors.toList());

            // Assert expected to result

            // Amount of data
            Assertions.assertEquals(lstRaw.size(), lstMd5.size());
            Assertions.assertEquals(lstRaw.size(), lstS1.size());
            Assertions.assertEquals(lstRaw.size(), lstS256.size());
            Assertions.assertEquals(lstRaw.size(), lstS512.size());

            // Contents
            for (int i = 0; i < lstRaw.size(); ++i) {
                Assertions.assertEquals(DigestUtils.md5Hex(lstRaw.get(i)), lstMd5.get(i));
                Assertions.assertEquals(DigestUtils.sha1Hex(lstRaw.get(i)), lstS1.get(i));
                Assertions.assertEquals(DigestUtils.sha256Hex(lstRaw.get(i)), lstS256.get(i));
                Assertions.assertEquals(DigestUtils.sha512Hex(lstRaw.get(i)), lstS512.get(i));
            }
        });
    }

    // Test eval function case(x1,y1,x2,y2, ..., xn, yn)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalCaseCatalystTest() {
        String q = "index=index_A | eval a=case(offset < 2, \"Less than two\", offset > 2, \"More than two\", offset == 2, \"Exactly two\")";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("offset");
            List<String> lst = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getAs(0).toString())
                    .collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, lst.size());
            // Compare values to expected
            List<String> expectedLst = Arrays
                    .asList(
                            "Less than two", "Less than two", "Less than two", "Less than two", "Exactly two",
                            "More than two", "More than two", "More than two", "More than two", "More than two",
                            "More than two", "More than two", "More than two", "More than two", "More than two",
                            "More than two", "More than two", "More than two", "More than two"
                    );
            Assertions.assertEquals(expectedLst, lst);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalCaseThrowsExceptionWhenArgumentsAreNotPaired() {
        final String q = "index=index_A | eval status=case(sourcetype=\"A:X:0\", \"complete\", sourceType=\"b:X:0\", \"failed\", \"nothing\")";
        final String testFile = "src/test/resources/eval_test_data1*.jsonl";
        final IllegalArgumentException argumentException = streamingTestUtil
                .performThrowingDPLTest(IllegalArgumentException.class, q, testFile, res -> {
                });

        final String expectedMessage = "Invalid number of arguments. Each condition must have a matching value.";
        Assertions
                .assertEquals(
                        expectedMessage, argumentException.getMessage(), "Should tell that an argument has no pair"
                );
    }

    // Test eval function validate(x1,y1,x2,y2, ..., xn, yn)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalValidateCatalystTest() {
        String q = "index=index_A | eval a=validate(offset < 10, \"Not less than 10\", offset < 9, \"Not less than 9\", offset < 6, \"Not less than 6\", offset > 0, \"Not more than 0\", offset == 0, \"Not 0\")";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a' and order by offset
            Dataset<Row> resA = res.select("a").orderBy("offset");
            List<String> lst = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getAs(0).toString())
                    .collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, lst.size());
            // Compare values to expected
            List<String> expectedLst = Arrays
                    .asList(
                            "Not 0", "Not 0", "Not 0", "Not 0", "Not 0", "Not 0", "Not 0", "Not 0", "Not less than 6",
                            "Not less than 6", "Not less than 6", "Not less than 9", "Not less than 10",
                            "Not less than 10", "Not less than 10", "Not less than 10", "Not less than 10",
                            "Not less than 10", "Not less than 10"
                    );

            Assertions.assertEquals(expectedLst, lst);
        });
    }

    // Test eval method tostring(x)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalTostring_NoOptionalArgument_CatalystTest() {
        String q = "index=index_A | eval a=tostring(true())";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> orderedDs = res.select("a").orderBy("a").distinct();
            List<String> lst = orderedDs.collectAsList().stream().map(r -> r.getString(0)).collect(Collectors.toList());

            // we should get one result because all = "true"
            Assertions.assertEquals(1, lst.size());
            // Compare values to expected
            List<String> expectedLst = Arrays.asList("true");

            Assertions.assertEquals(expectedLst, lst);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalToStringNullInput() {
        final String query = "index=index_A | eval a=tostring(null())";
        final String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(query, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema());
            final Dataset<Row> dataset = res.select("a").orderBy("a").distinct();
            final List<String> result = dataset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getString(0))
                    .collect(Collectors.toList());
            Assertions.assertEquals(1, result.size());
            Assertions.assertNull(result.get(0));
        });
    }

    // Test eval method tostring(x,y="hex")
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalTostring_Hex_CatalystTest() {
        String q = "index=index_A | eval a=tostring(offset, \"hex\")";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a' and order by offset
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            final List<String> lst = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getString(0))
                    .collect(Collectors.toList());

            // Get column 'offset' and order by value
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> srcLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());
            // check amount of results
            Assertions.assertEquals(19, lst.size());
            Assertions.assertEquals(19, srcLst.size());
            // Compare values to expected
            final List<String> expectedLst = new ArrayList<>();
            int executedLoops = 0;
            for (Long item : srcLst) {
                expectedLst.add("0x".concat(Integer.toHexString(item.intValue()).toUpperCase()));
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops);
            Assertions.assertEquals(expectedLst, lst);
        });
    }

    // Test eval method tostring(x,y="duration")
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalTostring_Duration_CatalystTest() {
        String q = "index=index_A | eval a=tostring(offset, \"duration\")";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a' and order by offset
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            final List<String> lst = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getString(0))
                    .collect(Collectors.toList());

            // Get column 'offset' and order by value
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> srcLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());
            // check amount of results
            Assertions.assertEquals(19, lst.size());
            Assertions.assertEquals(19, srcLst.size());
            // Compare values to expected
            final List<String> expectedLst = new ArrayList<>();
            int executedLoops = 0;
            for (Long item : srcLst) {
                expectedLst.add("00:00:".concat(item < 10 ? "0".concat(item.toString()) : item.toString()));
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops);
            Assertions.assertEquals(expectedLst, lst);
        });
    }

    // Test eval method tostring(x,y="commas")
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalTostring_Commas_CatalystTest() {
        String q = "index=index_A | eval a=tostring(12345.6789, \"commas\")";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<String> lst = resA.collectAsList().stream().map(r -> r.getString(0)).collect(Collectors.toList());

            // we should get one result
            Assertions.assertEquals(1, lst.size());
            // Compare values to expected
            Assertions.assertEquals("12,345.68", lst.get(0));
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalToStringDurationNullValueInputWithOption() {
        final String query = "index=index_A | eval a=tostring(null(), \"duration\")";
        final String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path
        streamingTestUtil.performDPLTest(query, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            final Dataset<Row> resultA = res.select("a").orderBy("a").distinct();
            final List<String> list = resultA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getString(0))
                    .collect(Collectors.toList());
            Assertions.assertEquals(1, list.size(), "Result should only have one value");
            Assertions.assertNull(list.get(0), "Result should be a null value");
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalToStringDurationDecimalValueRounding() {
        final String query = "index=index_A | eval a=tostring(\"10.5\", \"duration\") | eval b=tostring(\"10.4\", \"duration\")";
        final String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path
        streamingTestUtil.performDPLTest(query, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("b", DataTypes.StringType, true, new MetadataBuilder().build()),
            });
            Assertions.assertEquals(expectedSchema, res.schema(), "Result schema should match the expected schema");
            final Dataset<Row> resultA = res.select("a").orderBy("a").distinct();
            final Dataset<Row> resultB = res.select("b").orderBy("b").distinct();
            final List<String> resultListA = resultA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getString(0))
                    .collect(Collectors.toList());
            final List<String> resultListB = resultB
                    .collectAsList()
                    .stream()
                    .map(r -> r.getString(0))
                    .collect(Collectors.toList());
            // Rounding is based on the configured spark rounding mode. The default mode is HALF_UP, where 0.5 rounds to 1
            Assertions.assertEquals(1, resultListA.size(), "Result a list should only have one value");
            Assertions.assertEquals(1, resultListA.size(), "Result b list should only have one value");
            Assertions.assertEquals("00:00:11", resultListA.get(0), "Duration a result should be rounded up to 11");
            Assertions.assertEquals("00:00:10", resultListB.get(0), "Duration b result should be rounded down to 10");
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalToStringDurationsOverADayDoesNotRollOver() {
        final String query = "index=index_A | eval a=tostring(86401, \"duration\")";
        final String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path
        streamingTestUtil.performDPLTest(query, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema(), "Result schema should match the expected schema");
            final Dataset<Row> resultA = res.select("a").orderBy("a").distinct();
            final List<String> list = resultA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getString(0))
                    .collect(Collectors.toList());
            Assertions.assertEquals(1, list.size(), "Result should only have one value");
            Assertions.assertEquals("24:00:01", list.get(0));
        });
    }

    // Test eval method tostring(x,y="binary")
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void evalToStringConvertsToBinaryTest() {
        final String query = "index=index_A | eval a=tostring(42, \"binary\")";
        final String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(query, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema(), "results schema should match the expected schema");
            final Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            final List<String> resultsList = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getString(0))
                    .collect(Collectors.toList());
            Assertions
                    .assertEquals(Collections.singletonList("101010"), resultsList, "results list should match the expected list");
        });
    }

    // Test eval method tonumber(numstr, base)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalTonumberCatalystTest() {
        String q = "index=index_A | eval a=tonumber(\"0A4\", 16)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema());
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<String> resultList = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getString(0))
                    .collect(Collectors.toList());
            Assertions
                    .assertEquals(Collections.singletonList("164"), resultList, "result list should match the expected list");
        });
    }

    // Test eval method tonumber(numstr)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalTonumberNoBaseArgumentCatalystTest() {
        String q = "index=index_A | eval a=tonumber(\"12345\")";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema());
            final Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            final List<String> resultList = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getString(0))
                    .collect(Collectors.toList());
            Assertions
                    .assertEquals(Collections.singletonList("12345"), resultList, "result list should match the expected list");
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void evalToNumberNoBaseHandlesDoubleStringTest() {
        final String query = "index=index_A | eval a=tonumber(\"12.34\")";
        final String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(query, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema());
            final Dataset<Row> columnADataset = res.select("a").orderBy("a").distinct();
            final List<String> resultList = columnADataset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getString(0))
                    .collect(Collectors.toList());
            Assertions
                    .assertEquals(Collections.singletonList("12.34"), resultList, "result list should match the expected list");
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void evalToNumberThrowsExceptionOnNonDecimalBaseDouble() {
        final String query = "index=index_A | eval a=tonumber(\"12.34\", 2)";
        final String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        final StreamingQueryException exception = streamingTestUtil
                .performThrowingDPLTest(StreamingQueryException.class, query, testFile, res -> {
                });
        final String expectedMessage = "fractional values are only supported for base 10.";
        Assertions.assertTrue(exception.getMessage().contains(expectedMessage));
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void evalToNumberReturnsNullWhenStringFailsToParse() {
        final String query = "index=index_A | eval a=tonumber(\"test\")";
        final String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(query, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema());
            final Dataset<Row> columnADataset = res.select("a").orderBy("a").distinct();
            final List<String> resultList = columnADataset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getString(0))
                    .collect(Collectors.toList());
            Assertions
                    .assertEquals(Collections.singletonList(streamingTestUtil.getCtx().nullValue.value()), resultList, "result list should match the expected list");
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void evalToNumberNoBaseHandlesNegativeNumbersTest() {
        final String query = "index=index_A | eval a=tonumber(\"-12548\")";
        final String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(query, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema());
            final Dataset<Row> columnADataset = res.select("a").orderBy("a").distinct();
            final List<String> resultList = columnADataset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getString(0))
                    .collect(Collectors.toList());
            Assertions
                    .assertEquals(Collections.singletonList("-12548"), resultList, "result list should match the expected list");
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void evalToNumberNoBaseHandlesScientificNotationTest() {
        final String query = "index=index_A | eval a=tonumber(\"1e3\")";
        final String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(query, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema());
            final Dataset<Row> columnADataset = res.select("a").orderBy("a").distinct();
            final List<String> resultList = columnADataset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getString(0))
                    .collect(Collectors.toList());
            Assertions
                    .assertEquals(Collections.singletonList("1000"), resultList, "result list should match the expected list");
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalFunctionAcos() {
        String q = "index=index_A | eval a=acos(offset / 100)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });

            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Without orderBy collectAsList will change the order randomly. Order every column by offset.
            // Get column 'a'
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            final List<Double> lstA = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());

            // Get offset column
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> offsetLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, lstA.size());
            Assertions.assertEquals(19, offsetLst.size());

            // Compare values to expected
            final List<Double> expectedLst = new ArrayList<>();
            final org.apache.commons.math3.analysis.function.Acos acosFunction = new org.apache.commons.math3.analysis.function.Acos();

            int executedLoops = 0;
            for (Long val : offsetLst) {
                expectedLst.add(acosFunction.value(Double.valueOf(val / 100d)));
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops);
            Assertions.assertEquals(expectedLst, lstA);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalFunctionAcosh() {
        String q = "index=index_A | eval a=acosh(offset) ";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Without orderBy collectAsList will change the order randomly. Order every column by offset.
            // Get column 'a'
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            final List<Double> lstA = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());

            // Get offset column
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> offsetLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, lstA.size());
            Assertions.assertEquals(19, offsetLst.size());

            // Compare values to expected
            final List<Double> expectedLst = new ArrayList<>();
            final org.apache.commons.math3.analysis.function.Acosh acoshFunction = new org.apache.commons.math3.analysis.function.Acosh();

            int executedLoops = 0;
            for (Long val : offsetLst) {
                expectedLst.add(acoshFunction.value(Double.valueOf(val)));
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops);
            Assertions.assertEquals(expectedLst, lstA);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalFunctionCos() {
        String q = "index=index_A | eval a=cos(offset / 10)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });

            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Without orderBy collectAsList will change the order randomly. Order every column by offset.
            // Get column 'a'
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            final List<Double> lstA = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());

            // Get offest column
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> offsetLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, lstA.size());
            Assertions.assertEquals(19, offsetLst.size());

            // Compare values to expected
            final List<Double> expectedLst = new ArrayList<>();
            int executedLoops = 0;
            for (Long val : offsetLst) {
                expectedLst.add(Math.cos(Double.valueOf((double) val / 10d)));
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops);
            Assertions.assertEquals(expectedLst, lstA);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalFunctionCosh() {
        String q = "index=index_A | eval a=cosh(offset / 10)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Without orderBy collectAsList will change the order randomly. Order every column by offset.
            // Get column 'a'
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            final List<Double> lstA = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());

            // Get offset column
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> offsetLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, lstA.size());
            Assertions.assertEquals(19, offsetLst.size());

            // Compare values to expected
            final List<Double> expectedLst = new ArrayList<>();
            int executedLoops = 0;
            for (Long val : offsetLst) {
                expectedLst.add(Math.cosh(Double.valueOf((double) val / 10d)));
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops);
            Assertions.assertEquals(expectedLst, lstA);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalFunctionAsin() {
        String q = "index=index_A | eval a=asin(offset / 100)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });

            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            final List<Double> lstA = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());

            // Get offset column
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> offsetLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, lstA.size());

            // Compare values to expected
            final List<Double> expectedLst = new ArrayList<>();

            int executedLoops = 0;
            for (Long val : offsetLst) {
                expectedLst.add(Math.asin(Double.valueOf((double) val / 100d)));
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops);
            Assertions.assertEquals(expectedLst, lstA);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalFunctionAsinh() {
        String q = "index=index_A | eval a=asinh(offset)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });

            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            final List<Double> lstA = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());

            // Get offset column
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> offsetLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, lstA.size());
            Assertions.assertEquals(19, offsetLst.size());

            // Compare values to expected
            final List<Double> expectedLst = new ArrayList<>();
            final org.apache.commons.math3.analysis.function.Asinh asinhFunction = new org.apache.commons.math3.analysis.function.Asinh();

            int executedLoops = 0;
            for (Long val : offsetLst) {
                expectedLst.add(asinhFunction.value(Double.valueOf(val)));
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops);
            Assertions.assertEquals(expectedLst, lstA);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalFunctionSin() {
        String q = "index=index_A | eval a=sin(offset / 10)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });

            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            final List<Double> lstA = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());

            // Get offset column
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> offsetLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, lstA.size());
            Assertions.assertEquals(19, offsetLst.size());

            // Compare values to expected
            final List<Double> expectedLst = new ArrayList<>();

            int executedLoops = 0;
            for (Long val : offsetLst) {
                expectedLst.add(Math.sin(Double.valueOf((double) val / 10d)));
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops);
            Assertions.assertEquals(expectedLst, lstA);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalFunctionSinh() {
        String q = "index=index_A | eval a=sinh(offset / 10)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });

            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            final List<Double> lstA = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());

            // Get offset column
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> offsetLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, lstA.size());
            Assertions.assertEquals(19, offsetLst.size());

            // Compare values to expected
            final List<Double> expectedLst = new ArrayList<>();

            int executedLoops = 0;
            for (Long val : offsetLst) {
                expectedLst.add(Math.sinh(Double.valueOf((double) val / 10d)));
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops);
            Assertions.assertEquals(expectedLst, lstA);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalFunctionAtan() {
        String q = "index=index_A | eval a=atan(offset)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });

            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            final List<Double> lstA = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());

            // Get offset column
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> offsetLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, offsetLst.size());
            Assertions.assertEquals(19, lstA.size());

            // Compare values to expected
            final List<Double> expectedLst = new ArrayList<>();

            int executedLoops = 0;
            for (Long val : offsetLst) {
                expectedLst.add(Math.atan(Double.valueOf(val))); // atan
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops);
            Assertions.assertEquals(expectedLst, lstA);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalFunctionAtanh() {
        String q = "index=index_A | eval a=atanh(offset / 100)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });

            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            final List<Double> lstA = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());

            // Get offset column
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> offsetLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, offsetLst.size());
            Assertions.assertEquals(19, lstA.size());

            // Compare values to expected
            final List<Double> expectedLst = new ArrayList<>();
            final org.apache.commons.math3.analysis.function.Atanh atanhFunction = new org.apache.commons.math3.analysis.function.Atanh();

            int executedLoops = 0;
            for (Long val : offsetLst) {
                expectedLst.add(atanhFunction.value(Double.valueOf((double) val / 100d))); // atanh
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops);
            Assertions.assertEquals(expectedLst, lstA);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalFunctionTan() {
        String q = "index=index_A | eval a=tan(offset / 10)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });

            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            final List<Double> lstA = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());

            // Get offset column
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> offsetLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, offsetLst.size());
            Assertions.assertEquals(19, lstA.size());

            // Compare values to expected
            final List<Double> expectedLst = new ArrayList<>();

            int executedLoops = 0;
            for (Long val : offsetLst) {
                expectedLst.add(Math.tan(Double.valueOf((double) val / 10d))); // tan
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops);
            Assertions.assertEquals(expectedLst, lstA);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalFunctionTanh() {
        String q = "index=index_A | eval a=tanh(offset / 10)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });

            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            final List<Double> lstA = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());

            // Get offset column
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> offsetLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, offsetLst.size());
            Assertions.assertEquals(19, lstA.size());

            // Compare values to expected
            final List<Double> expectedLst = new ArrayList<>();

            int executedLoops = 0;
            for (Long val : offsetLst) {
                expectedLst.add(Math.tanh(Double.valueOf((double) val / 10d))); // tanh
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops);
            Assertions.assertEquals(expectedLst, lstA);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalFunctionAtan2() {
        String q = "index=index_A | eval a=atan2(offset / 10, offset / 20)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build()),
            });

            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            final List<Double> lstA = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());

            // Get offset column
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> offsetLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, offsetLst.size());
            Assertions.assertEquals(19, lstA.size());

            // Compare values to expected
            final List<Double> expectedLst = new ArrayList<>();

            int executedLoops = 0;
            for (Long val : offsetLst) {
                expectedLst.add(Math.atan2(Double.valueOf((double) val / 10d), Double.valueOf((double) val / 20d))); // atan2
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops);
            Assertions.assertEquals(expectedLst, lstA);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void evalAvgTest() {
        String q = "index=index_A | eval a=avg(offset, 1, 2)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.IntegerType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema

            // Get column 'a'
            final Dataset<Row> a = res.select("a").orderBy("offset");
            final List<Integer> aList = a.collectAsList().stream().map(r -> r.getInt(0)).collect(Collectors.toList());

            // Get offset column
            final Dataset<Row> offset = res.select("offset").orderBy("offset");
            final List<Long> offsetList = offset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            Assertions.assertEquals(19, aList.size());
            Assertions.assertEquals(19, offsetList.size());
            int loopsExecuted = 0;
            for (int i = 0; i < offsetList.size(); i++) {
                loopsExecuted++;
                Assertions.assertEquals(Math.round((offsetList.get(i) + 1 + 2) / 3.0), (long) aList.get(i));
            }
            Assertions.assertEquals(19, loopsExecuted);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void evalAvgWithStringsTest() { // Should ignore non-numerical Strings
        String q = "index=index_A | eval a=avg(\"foo\", offset, \"1\", \"bar\")";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.IntegerType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema

            // Get column 'a'
            final Dataset<Row> a = res.select("a").orderBy("offset");
            final List<Integer> aList = a.collectAsList().stream().map(r -> r.getInt(0)).collect(Collectors.toList());

            // Get offset column
            final Dataset<Row> offset = res.select("offset").orderBy("offset");
            final List<Long> offsetList = offset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            Assertions.assertEquals(19, aList.size());
            Assertions.assertEquals(19, offsetList.size());
            int loopsExecuted = 0;
            for (int i = 0; i < offsetList.size(); i++) {
                Assertions.assertEquals(Math.round((offsetList.get(i) + 1) / 2.0), (long) aList.get(i));
                loopsExecuted++;
            }
            Assertions.assertEquals(19, loopsExecuted);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void evalAvgWithDoublesTest() {
        String q = "index=index_A | eval a=avg(offset, 1.5, 3.5)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.IntegerType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema

            // Get column 'a'
            final Dataset<Row> a = res.select("a").orderBy("offset");
            final List<Integer> aList = a.collectAsList().stream().map(r -> r.getInt(0)).collect(Collectors.toList());

            // Get offset column
            final Dataset<Row> offset = res.select("offset").orderBy("offset");
            final List<Long> offsetList = offset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            Assertions.assertEquals(19, aList.size());
            Assertions.assertEquals(19, offsetList.size());
            int loopsExecuted = 0;
            for (int i = 0; i < offsetList.size(); i++) {
                Assertions.assertEquals(Math.round((offsetList.get(i) + 1.5 + 3.5) / 3.0), (long) aList.get(i));
                loopsExecuted++;
            }
            Assertions.assertEquals(19, loopsExecuted);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void evalAvgWithArithmeticsTest() {
        String q = "index=index_A | eval a=avg(offset, 1 + 4, 5 + 6)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.IntegerType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema

            // Get column 'a'
            final Dataset<Row> a = res.select("a").orderBy("offset");
            final List<Integer> aList = a.collectAsList().stream().map(r -> r.getInt(0)).collect(Collectors.toList());

            // Get offset column
            final Dataset<Row> offset = res.select("offset").orderBy("offset");
            final List<Long> offsetList = offset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            Assertions.assertEquals(19, aList.size());
            Assertions.assertEquals(19, offsetList.size());
            int loopsExecuted = 0;
            for (int i = 0; i < offsetList.size(); i++) {
                Assertions.assertEquals(Math.round((offsetList.get(i) + 5 + 11) / 3.0), (long) aList.get(i));
                loopsExecuted++;
            }
            Assertions.assertEquals(19, loopsExecuted);
        });
    }

    // Test eval method hypot(x,y)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalHypotCatalystTest() {
        String q = "index=index_A | eval a=hypot(offset, offset)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            final List<Double> lst = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());

            // Get source column
            final Dataset<Row> resOffset = res.select("offset").orderBy("offset");
            final List<Long> srcLst = resOffset
                    .collectAsList()
                    .stream()
                    .map(r -> r.getLong(0))
                    .collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, lst.size());
            Assertions.assertEquals(srcLst.size(), lst.size());

            // Compare values to expected
            final List<Double> expectedLst = new ArrayList<>();

            int loopsExecuted = 0;
            for (Long val : srcLst) {
                expectedLst.add(Math.hypot(Double.valueOf(val), Double.valueOf(val)));
                loopsExecuted++;
            }
            Assertions.assertEquals(19, loopsExecuted);
            Assertions.assertEquals(expectedLst, lst);
        });
    }

    // Test eval function cidrmatch
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalCidrmatchCatalystTest() {
        final String q = "index=index_A | eval a=cidrmatch(\"192.168.2.0/24\", ip)";
        final String testFile = "src/test/resources/eval_test_ips*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("ip", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.BooleanType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema(), "results schema should match the expected schema");
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            final List<Boolean> resultsList = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getBoolean(0))
                    .collect(Collectors.toList());
            Assertions
                    .assertEquals(3, resultsList.size(), "we should get the same amount of results back as we put in");
            final List<Boolean> expectedLst = Arrays.asList(true, false, true);
            Assertions.assertEquals(expectedLst, resultsList, "results list should equal the expected list");
        });
    }

    // Test eval method coalesce(x, ...)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalCoalesceCatalystTest() {
        String q = "index=index_A | eval a=coalesce(null(),index) | eval b=coalesce(index, null()) | eval c=coalesce(null())";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("b", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("c", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<Row> lst = resA.collectAsList();

            // Get column 'b'
            Dataset<Row> resB = res.select("b").orderBy("b").distinct();
            List<Row> lstB = resB.collectAsList();

            // Get column 'c'
            Dataset<Row> resC = res.select("c").orderBy("c").distinct();
            List<Row> lstC = resC.collectAsList();

            // Compare values to expected
            Assertions.assertEquals(1, lst.size());
            Assertions.assertEquals(1, lstB.size());
            Assertions.assertEquals(1, lstC.size());
            Assertions.assertEquals("index_A", lst.get(0).getString(0));
            Assertions.assertEquals("index_A", lstB.get(0).getString(0));
            Assertions.assertEquals(null, lstC.get(0).getString(0));
        });
    }

    // Test eval method in(field, value_list)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalInCatalystTest() {
        String q = "index=index_A | eval a=in(ip,\"192.168.2.1\",\"127.0.0.91\", \"127.0.0.1\")";
        String testFile = "src/test/resources/eval_test_ips*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("ip", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.BooleanType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("offset");
            List<Boolean> lst = resA.collectAsList().stream().map(r -> r.getBoolean(0)).collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(3, lst.size());
            // Compare values to expected
            List<Boolean> expectedLst = Arrays.asList(true, false, true);

            Assertions.assertEquals(expectedLst, lst);
        });
    }

    // Test eval method like(text, pattern)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalLikeCatalystTest() {
        String q = "index=index_A | eval a=like(ip,\"192.168.3%\")";
        String testFile = "src/test/resources/eval_test_ips*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("ip", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.BooleanType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("offset");
            List<Boolean> lst = resA.collectAsList().stream().map(r -> r.getBoolean(0)).collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(3, lst.size());
            // Compare values to expected
            List<Boolean> expectedLst = Arrays.asList(false, true, false);

            Assertions.assertEquals(expectedLst, lst);
        });
    }

    // Test eval method match(subject, regex)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalMatchCatalystTest() {
        String q = "index=index_A | eval a=match(ip,\"^\\d{1,3}\\.\\d{1,3}\\.\\d{1,3}\\.\\d{1,3}\")";
        String testFile = "src/test/resources/eval_test_ips*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("ip", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.BooleanType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("offset");
            List<Boolean> lst = resA.collectAsList().stream().map(r -> r.getBoolean(0)).collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(3, lst.size());
            // Compare values to expected
            List<Boolean> expectedLst = Arrays.asList(true, true, true);

            Assertions.assertEquals(expectedLst, lst);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalIfMatchCatalystTest() {
        String q = "index=index_A | eval a=if(match(ip,\"3\"),1,0)";
        String testFile = "src/test/resources/eval_test_ips*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("ip", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.createArrayType(DataTypes.StringType, true), true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("offset");
            List<String> lst = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getList(0).get(0).toString())
                    .collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(3, lst.size());
            // Compare values to expected
            List<String> expectedLst = Arrays.asList("0", "1", "0");

            Assertions.assertEquals(expectedLst, lst);
        });
    }

    // Test eval method mvfind(mvfield, "regex")
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalMvfindCatalystTest() {
        String q = "index=index_A | eval a=mvfind(mvappend(\"random\",\"192.168.1.1\",\"192.168.10.1\"),\"^\\d{1,3}\\.\\d{1,3}\\.\\d{1,3}\\.\\d{1,3}$\")";
        String testFile = "src/test/resources/eval_test_ips*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("ip", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.IntegerType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<Integer> lst = resA.collectAsList().stream().map(r -> r.getInt(0)).collect(Collectors.toList());

            // Compare values to expected
            Assertions.assertEquals(1, lst.get(0));
        });
    }

    // Test eval method mvindex(mvfield, startindex [,endindex])
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalMvindexCatalystTest() {
        String q = "index=index_A | eval a=mvindex(mvappend(\"mv1\",\"mv2\",\"mv3\",\"mv4\",\"mv5\"),2) "
                + "| eval b=mvindex(mvappend(\"mv1\",\"mv2\",\"mv3\",\"mv4\",\"mv5\"),2, 3)"
                + "| eval c=mvindex(mvappend(\"mv1\",\"mv2\",\"mv3\",\"mv4\",\"mv5\"),-1)";
        String testFile = "src/test/resources/eval_test_ips*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("ip", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.createArrayType(DataTypes.StringType, false), true, new MetadataBuilder().build()), new StructField("b", DataTypes.createArrayType(DataTypes.StringType, false), true, new MetadataBuilder().build()), new StructField("c", DataTypes.createArrayType(DataTypes.StringType, false), true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<List<Object>> lst = resA.collectAsList().stream().map(r -> r.getList(0)).collect(Collectors.toList());

            // Get column 'b'
            Dataset<Row> resB = res.select("b").orderBy("b").distinct();
            List<List<Object>> lstB = resB.collectAsList().stream().map(r -> r.getList(0)).collect(Collectors.toList());

            // Get column 'c'
            Dataset<Row> resC = res.select("c").orderBy("c").distinct();
            List<List<Object>> lstC = resC.collectAsList().stream().map(r -> r.getList(0)).collect(Collectors.toList());

            // Compare values to expected
            Assertions.assertEquals("[mv3]", lst.get(0).toString());
            Assertions.assertEquals("[mv3, mv4]", lstB.get(0).toString());
            Assertions.assertEquals("[mv5]", lstC.get(0).toString());
        });
    }

    // Test eval method mvjoin(mvfield, str)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalMvjoinCatalystTest() {
        String q = "index=index_A | eval a=mvjoin(mvappend(\"mv1\",\"mv2\",\"mv3\",\"mv4\",\"mv5\"),\";;\") "
                + "<!--| eval b=mvindex(mvappend(\"mv1\",\"mv2\",\"mv3\",\"mv4\",\"mv5\"),2, 3)--> ";
        String testFile = "src/test/resources/eval_test_ips*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("ip", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<String> lst = resA.collectAsList().stream().map(r -> r.getString(0)).collect(Collectors.toList());

            // Compare values to expected
            Assertions.assertEquals("mv1;;mv2;;mv3;;mv4;;mv5", lst.get(0));
        });
    }

    // Test eval method mvrange(start, end, step)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalMvrangeCatalystTest() {
        String q = "index=index_A | eval a=mvrange(1514834731,1524134919,\"7d\")" + "| eval b=mvrange(1, 10, 2)";
        String testFile = "src/test/resources/eval_test_ips*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("ip", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.createArrayType(DataTypes.StringType, false), true, new MetadataBuilder().build()), new StructField("b", DataTypes.createArrayType(DataTypes.StringType, false), true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<List<Object>> lst = resA.collectAsList().stream().map(r -> r.getList(0)).collect(Collectors.toList());

            // Get column 'b'
            Dataset<Row> resB = res.select("b").orderBy("b").distinct();
            List<List<Object>> lstB = resB.collectAsList().stream().map(r -> r.getList(0)).collect(Collectors.toList());

            // Compare values to expected
            Assertions
                    .assertEquals(
                            "[1514834731, " + "1515439531, " + "1516044331, " + "1516649131, " + "1517253931, "
                                    + "1517858731, " + "1518463531, " + "1519068331, " + "1519673131, " + "1520277931, "
                                    + "1520882731, " + "1521487531, " + "1522092331, " + "1522697131, " + "1523301931, "
                                    + "1523906731]",
                            lst.get(0).toString()
                    );
            Assertions.assertEquals("[1, " + "3, " + "5, " + "7, " + "9]", lstB.get(0).toString());
        });
    }

    // Test eval method mvsort(mvfield)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalMvsortCatalystTest() {
        String q = "index=index_A | eval a=mvsort(mvappend(\"6\", \"4\", \"Aa\", \"Bb\", \"aa\", \"cd\", \"g\", \"b\", \"10\", \"11\", \"100\"))";
        String testFile = "src/test/resources/eval_test_ips*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("ip", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.createArrayType(DataTypes.StringType, false), false, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<List<Object>> lst = resA.collectAsList().stream().map(r -> r.getList(0)).collect(Collectors.toList());

            // Compare values to expected
            Assertions
                    .assertEquals(
                            "[10, " + "100, " + "11, " + "4, " + "6, " + "Aa, " + "Bb, " + "aa, " + "b, " + "cd, "
                                    + "g]",
                            lst.get(0).toString()
                    );
        });
    }

    // Test eval method mvzip(x,y,"z")
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalMvzipCatalystTest() {
        String q = "index=index_A | eval mv1=mvappend(\"mv1-1\",\"mv1-2\",\"mv1-3\") | eval mv2=mvappend(\"mv2-1\",\"mv2-2\",\"mv2-3\")"
                + "| eval a=mvzip(mv1, mv2) | eval b=mvzip(mv1, mv2, \"=\")";
        String testFile = "src/test/resources/eval_test_ips*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("ip", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("mv1", DataTypes.createArrayType(DataTypes.StringType, false), false, new MetadataBuilder().build()), new StructField("mv2", DataTypes.createArrayType(DataTypes.StringType, false), false, new MetadataBuilder().build()), new StructField("a", DataTypes.createArrayType(DataTypes.StringType, false), true, new MetadataBuilder().build()), new StructField("b", DataTypes.createArrayType(DataTypes.StringType, false), true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<List<Object>> lst = resA.collectAsList().stream().map(r -> r.getList(0)).collect(Collectors.toList());

            // Get column 'b'
            Dataset<Row> resB = res.select("b").orderBy("b").distinct();
            List<List<Object>> lstB = resB.collectAsList().stream().map(r -> r.getList(0)).collect(Collectors.toList());

            // Compare values to expected
            Assertions.assertEquals("[mv1-1,mv2-1, " + "mv1-2,mv2-2, " + "mv1-3,mv2-3]", lst.get(0).toString());
            Assertions.assertEquals("[mv1-1=mv2-1, " + "mv1-2=mv2-2, " + "mv1-3=mv2-3]", lstB.get(0).toString());
        });
    }

    // Test eval method commands(x)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalCommandsCatalystTest() {
        String q = "index=index_A | eval a=commands(\"search foo | stats count | sort count\") "
                + "| eval b=commands(\"eval a=random() | eval b=a % 10 | stats avg(b) as avg min(b) as min max(b) as max var(b) as var | table avg min max var\")";
        String testFile = "src/test/resources/eval_test_ips*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("ip", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.createArrayType(DataTypes.StringType, false), true, new MetadataBuilder().build()), new StructField("b", DataTypes.createArrayType(DataTypes.StringType, false), true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();

            List<List<Object>> lst = resA.collectAsList().stream().map(r -> r.getList(0)).collect(Collectors.toList());

            // Get column 'b'
            Dataset<Row> resB = res.select("b").orderBy("b").distinct();
            List<List<Object>> lstB = resB.collectAsList().stream().map(r -> r.getList(0)).collect(Collectors.toList());

            // Compare values to expected
            Assertions.assertEquals("[search, stats, sort]", lst.get(0).toString());
            Assertions.assertEquals("[eval, eval, stats, table]", lstB.get(0).toString());
        });
    }

    // Test eval isbool(x) / isint(x) / isnum(x) / isstr(x)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalIsTypeCatalystTest() {
        String q = "index=index_A | eval isBoolean = isbool(true()) | eval isNotBoolean = isbool(1) "
                + "| eval isInt = isint(1) | eval isNotInt = isint(\"a\") "
                + "| eval isNum = isnum(5.4) | eval isNotNum = isnum(false()) "
                + "| eval isStr = isstr(\"a\") | eval isNotStr = isstr(3)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("isBoolean", DataTypes.BooleanType, true, new MetadataBuilder().build()),
                    new StructField("isNotBoolean", DataTypes.BooleanType, true, new MetadataBuilder().build()),
                    new StructField("isInt", DataTypes.BooleanType, true, new MetadataBuilder().build()),
                    new StructField("isNotInt", DataTypes.BooleanType, true, new MetadataBuilder().build()),
                    new StructField("isNum", DataTypes.BooleanType, true, new MetadataBuilder().build()),
                    new StructField("isNotNum", DataTypes.BooleanType, true, new MetadataBuilder().build()),
                    new StructField("isStr", DataTypes.BooleanType, true, new MetadataBuilder().build()),
                    new StructField("isNotStr", DataTypes.BooleanType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Boolean
            Dataset<Row> ds_isBoolean = res.select("isBoolean").orderBy("isBoolean").distinct();
            List<Row> lst_isBoolean = ds_isBoolean.collectAsList();
            Assertions.assertTrue(lst_isBoolean.get(0).getBoolean(0));

            Dataset<Row> ds_isNotBoolean = res.select("isNotBoolean").orderBy("isNotBoolean").distinct();
            List<Row> lst_isNotBoolean = ds_isNotBoolean.collectAsList();
            Assertions.assertFalse(lst_isNotBoolean.get(0).getBoolean(0));

            // Integer
            Dataset<Row> ds_isInt = res.select("isInt").orderBy("isInt").distinct();
            List<Row> lst_isInt = ds_isInt.collectAsList();
            Assertions.assertTrue(lst_isInt.get(0).getBoolean(0));

            Dataset<Row> ds_isNotInt = res.select("isNotInt").orderBy("isNotInt").distinct();
            List<Row> lst_isNotInt = ds_isNotInt.collectAsList();
            Assertions.assertFalse(lst_isNotInt.get(0).getBoolean(0));

            // Numeric
            Dataset<Row> ds_isNum = res.select("isNum").orderBy("isNum").distinct();
            List<Row> lst_isNum = ds_isNum.collectAsList();
            Assertions.assertTrue(lst_isNum.get(0).getBoolean(0));

            Dataset<Row> ds_isNotNum = res.select("isNotNum").orderBy("isNotNum").distinct();
            List<Row> lst_isNotNum = ds_isNotNum.collectAsList();
            Assertions.assertFalse(lst_isNotNum.get(0).getBoolean(0));

            // String
            Dataset<Row> ds_isStr = res.select("isStr").orderBy("isStr").distinct();
            List<Row> lst_isStr = ds_isStr.collectAsList();
            Assertions.assertTrue(lst_isStr.get(0).getBoolean(0));

            Dataset<Row> ds_isNotStr = res.select("isNotStr").orderBy("isNotStr").distinct();
            List<Row> lst_isNotStr = ds_isNotStr.collectAsList();
            Assertions.assertFalse(lst_isNotStr.get(0).getBoolean(0));
        });
    }

    // Test eval isnull(x) and isnotnull(x)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalIsNullCatalystTest() {
        String q = "index=index_A | eval a = isnull(null()) | eval b = isnull(true()) | eval c = isnotnull(null()) | eval d = isnotnull(true())";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.BooleanType, false, new MetadataBuilder().build()),
                    new StructField("b", DataTypes.BooleanType, false, new MetadataBuilder().build()),
                    new StructField("c", DataTypes.BooleanType, false, new MetadataBuilder().build()),
                    new StructField("d", DataTypes.BooleanType, false, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Boolean
            Dataset<Row> ds_isNull = res.select("a").orderBy("a").distinct();
            List<Row> lst_isNull = ds_isNull.collectAsList();
            Assertions.assertTrue(lst_isNull.get(0).getBoolean(0));

            Dataset<Row> ds_isNotNull = res.select("b").orderBy("b").distinct();
            List<Row> lst_isNotNull = ds_isNotNull.collectAsList();
            Assertions.assertFalse(lst_isNotNull.get(0).getBoolean(0));

            Dataset<Row> ds_isNull2 = res.select("c").orderBy("c").distinct();
            List<Row> lst_isNull2 = ds_isNull2.collectAsList();
            Assertions.assertFalse(lst_isNull2.get(0).getBoolean(0));

            Dataset<Row> ds_isNotNull2 = res.select("d").orderBy("d").distinct();
            List<Row> lst_isNotNull2 = ds_isNotNull2.collectAsList();
            Assertions.assertTrue(lst_isNotNull2.get(0).getBoolean(0));
        });
    }

    // Test eval typeof(x)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalTypeofCatalystTest() {
        String q = "index=index_A | eval a = typeof(12) | eval b = typeof(\"string\") | eval c = typeof(1==2)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("b", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("c", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // number
            Dataset<Row> dsNumber = res.select("a").orderBy("a").distinct();
            List<Row> dsNumberLst = dsNumber.collectAsList();
            Assertions.assertEquals("Number", dsNumberLst.get(0).getString(0));

            // string
            Dataset<Row> dsString = res.select("b").orderBy("b").distinct();
            List<Row> dsStringLst = dsString.collectAsList();
            Assertions.assertEquals("String", dsStringLst.get(0).getString(0));

            // boolean
            Dataset<Row> dsBoolean = res.select("c").orderBy("c").distinct();
            List<Row> dsBooleanLst = dsBoolean.collectAsList();
            Assertions.assertEquals("Boolean", dsBooleanLst.get(0).getString(0));
        });
    }

    @Disabled(value = "eval does not support non-existing fields, pth-10 issue #47")
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalTypeofInvalid() {
        String q = "index=index_A | eval d = typeof(badfield)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("d", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema

            // invalid
            Dataset<Row> dsInvalid = res.select("d").orderBy("d").distinct();
            List<Row> dsInvalidLst = dsInvalid.collectAsList();
            Assertions.assertEquals("Invalid", dsInvalidLst.get(0).getString(0));
        });
    }

    // Test eval method mvappend(x, ...)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseMvappendCatalystTest() {
        String q = "index=index_A | eval a = mvappend(\"Hello\",\"World\")";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.createArrayType(DataTypes.StringType, false), false, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            //Assertions.assertEquals(schema, res.schema().toString());
            Dataset<Row> resMvAppend = res.select("a").orderBy("a").distinct();
            List<Row> lst = resMvAppend.collectAsList();

            Assertions.assertEquals("[Hello, World]", lst.get(0).getList(0).toString());
            Assertions.assertEquals(1, lst.size());
        });
    }

    // Test eval method mvcount(mvfield)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseMvcountCatalystTest() {
        String q = "index=index_A | eval one_value = mvcount(mvappend(offset)) | eval two_values = mvcount(mvappend(index, offset))";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("one_value", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("two_values", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get results
            Dataset<Row> res1V = res.select("one_value").orderBy("one_value").distinct();
            Dataset<Row> res2V = res.select("two_values").orderBy("two_values").distinct();

            // Collect results to list
            List<Row> lst1V = res1V.collectAsList();
            List<Row> lst2V = res2V.collectAsList();

            // Assert to expected values
            Assertions.assertEquals("1", lst1V.get(0).get(0));
            Assertions.assertEquals("2", lst2V.get(0).get(0));
        });
    }

    // Test eval method mvdedup(mvfield)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseMvdedupCatalystTest() {
        String q = "index=index_A | eval a = mvdedup(mvappend(\"1\",\"2\",\"3\",\"1\",\"2\",\"4\"))";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.createArrayType(DataTypes.StringType, false), true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<Row> lstA = resA.collectAsList();
            Assertions.assertEquals("[1, 2, 3, 4]", lstA.get(0).getList(0).toString());
        });
    }

    // Test eval method mvfilter(x)
    @Disabled("mvfilter is not implemented yet, PTH-10 issue #327")
    @Test
    public void parseMvfilterCatalystTest() {
        String q = "index=index_A | eval email = mvappend(\"aa@bb.example.test\",\"aa@yy.example.test\",\"oo@ii.example.test\",\"zz@uu.example.test\",\"auau@uiui.example.test\") | eval a = mvfilter( email != \"aa@bb.example.test\" )";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            Dataset<Row> resEmail = res.select("email");

            Dataset<Row> resA = res.select("a");
            //            List<Row> lstA = resA.collectAsList();
            //            Assertions.assertEquals("1\n2\n3\n4", lstA.get(0).getString(0));
        });
    }

    // Test eval strptime()
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalStrptimeCatalystTest() {
        String q = "index=index_A | eval a=strptime(\"2018-08-13 11:22:33\",\"%Y-%m-%d %H:%M:%S\") "
                + "| eval b=strptime(\"2018-08-13 11:22:33 11 AM PST\",\"%Y-%m-%d %T %I %p %Z\") ";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("b", DataTypes.LongType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<Row> lstA = resA.collectAsList();

            Dataset<Row> resB = res.select("b").orderBy("b").distinct();
            List<Row> lstB = resB.collectAsList();

            // Assert equals with expected
            Assertions.assertEquals(1534159353L, lstA.get(0).getLong(0));
            Assertions.assertEquals(1534184553L, lstB.get(0).getLong(0));
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalStrftimeCatalystTest() {
        String q = "index=index_A | eval a=strftime(1534159353,\"%Y-%m-%d %H:%M:%S\") "
                + "| eval b=strftime(1534188153,\"%Y-%m-%d %T %I %p %Z\")";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<Row> lstA = resA.collectAsList();
            Dataset<Row> resB = res.select("b").orderBy("b").distinct();
            List<Row> lstB = resB.collectAsList();

            //Assert equals with expected
            Assertions.assertEquals("2018-08-13 11:22:33", lstA.get(0).getString(0));
            Assertions.assertEquals("2018-08-13 19:22:33 07 PM UTC", lstB.get(0).getString(0));
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalStrftimeOnField() {
        String q = "index=index_A | eval unix_time=\"1534159353\""
                + "| eval a=strftime(unix_time,\"%Y-%m-%d %H:%M:%S\")";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<Row> lstA = resA.collectAsList();

            //Assert equals with expected
            Assertions.assertEquals("2018-08-13 11:22:33", lstA.get(0).getString(0));
        });
    }

    // Test eval method split(field,delimiter)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalSplitCatalystTest() {
        String q = "index=index_A | eval a=split(\"a;b;c;d;e;f;g;h\",\";\") "
                + "| eval b=split(\"1,2,3,4,5,6,7,8,9,10\",\",\")";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.createArrayType(DataTypes.StringType, false), false, new MetadataBuilder().build()), new StructField("b", DataTypes.createArrayType(DataTypes.StringType, false), false, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<Row> lstA = resA.collectAsList();

            Dataset<Row> resB = res.select("b").orderBy("b").distinct();
            List<Row> lstB = resB.collectAsList();

            // Assert equals with expected
            Assertions.assertEquals("[a, b, c, d, e, f, g, h]", lstA.get(0).getList(0).toString());
            Assertions.assertEquals("[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]", lstB.get(0).getList(0).toString());
        });
    }

    // Test eval method relative_time(unixtime, modifier)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalRelative_timeCatalystTest() {
        String q = "index=index_A | eval a=relative_time(1645092037, \"-7d\") "
                + "| eval b=relative_time(1645092037,\"@d\")";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("b", DataTypes.LongType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<Row> lstA = resA.collectAsList();

            Dataset<Row> resB = res.select("b").orderBy("b").distinct();
            List<Row> lstB = resB.collectAsList();

            // Assert equals with expected
            Assertions.assertEquals(1644487237L, lstA.get(0).getLong(0));
            Assertions.assertEquals(1645048800L, lstB.get(0).getLong(0));
        });
    }

    // Test eval method min(x, ...) and max(x, ...)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalMinMaxCatalystTest() {
        String q = "index=index_A | eval a=min(offset, offset - 2, offset - 3, offset - 4, offset - 5, offset) | eval b=max(offset, offset - 1, offset + 5) ";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("b", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            final List<Row> lstA = resA.collectAsList();

            final Dataset<Row> resB = res.select("b").orderBy("offset");
            final List<Row> lstB = resB.collectAsList();

            final Dataset<Row> srcDs = res.select("offset").orderBy("offset");
            final List<Row> srcLst = srcDs.collectAsList();

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, lstA.size());
            Assertions.assertEquals(19, lstB.size());
            Assertions.assertEquals(19, srcLst.size());

            int executedLoops = 0;
            // Assert equals with expected
            for (int i = 0; i < srcLst.size(); i++) {
                Assertions.assertEquals(srcLst.get(i).getLong(0) - 5, Double.parseDouble(lstA.get(i).getString(0)));
                Assertions.assertEquals(srcLst.get(i).getLong(0) + 5, Double.parseDouble(lstB.get(i).getString(0)));
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops);
        });
    }

    // Test eval method min(x, ...) and max(x, ...) with String
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalMinMaxWithStringCatalystTest() {
        String q = "index=index_A | eval a=min(offset, \"foo\") | eval b=max(offset, \"foo\") ";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("b", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            final List<Row> lstA = resA.collectAsList();

            final Dataset<Row> resB = res.select("b").orderBy("offset");
            final List<Row> lstB = resB.collectAsList();

            final Dataset<Row> srcDs = res.select("offset").orderBy("offset");
            final List<Row> srcLst = srcDs.collectAsList();

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(19, lstA.size());
            Assertions.assertEquals(19, lstB.size());
            Assertions.assertEquals(19, srcLst.size());

            int executedLoops = 0;
            // Assert equals with expected
            for (int i = 0; i < srcLst.size(); i++) {
                Assertions.assertEquals(srcLst.get(i).getLong(0), Long.parseLong(lstA.get(i).getString(0)));
                Assertions.assertEquals("foo", lstB.get(i).getString(0));
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops);
        });
    }

    // Test eval method min(x, ...) and max(x, ...) with String
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalMinMaxWithStringNumbersCatalystTest() {
        String q = "index=index_A | eval a=min(\"9\", \"10\", \"foo\") | eval b=max(\"9\", \"10\", \"foo\") ";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("b", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            final List<Row> lstA = resA.collectAsList();

            final Dataset<Row> resB = res.select("b").orderBy("offset");
            final List<Row> lstB = resB.collectAsList();

            // Assert equals with expected
            Assertions.assertEquals(19, lstA.size());
            Assertions.assertEquals(19, lstB.size());
            int executedLoops = 0;
            for (int i = 0; i < lstA.size(); i++) {
                Assertions.assertEquals("10", lstA.get(i).getString(0));
                Assertions.assertEquals("foo", lstB.get(i).getString(0));
                executedLoops++;
            }

            Assertions.assertEquals(19, executedLoops);
        });
    }

    // Test eval method min(x, ...) and max(x, ...) with String
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalMinMaxWithStringDecimalsCatalystTest() {
        String q = "index=index_A | eval a=min(\"10.0\", \"4.7\") | eval b=max(\"10.0\", \"4.7\") ";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("b", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            final List<Row> lstA = resA.collectAsList();

            final Dataset<Row> resB = res.select("b").orderBy("offset");
            final List<Row> lstB = resB.collectAsList();

            // Assert equals with expected
            Assertions.assertEquals(19, lstA.size());
            Assertions.assertEquals(19, lstB.size());

            int executedLoops = 0;
            for (int i = 0; i < lstA.size(); i++) {
                Assertions.assertEquals("4.7", lstA.get(i).getString(0));
                Assertions.assertEquals("10.0", lstB.get(i).getString(0));
                executedLoops++;
            }
            Assertions.assertEquals(19, executedLoops);
        });
    }

    // Test eval json_valid()
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalJSONValidCatalystTest() {
        String q = " index=index_A | eval a=json_valid(_raw) | eval b=json_valid(json_field)";
        String testFile = "src/test/resources/eval_test_json*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("json_field", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("xml_field", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.BooleanType, true, new MetadataBuilder().build()),
                    new StructField("b", DataTypes.BooleanType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<Row> lst = resA.collectAsList();

            // Get column 'a'
            Dataset<Row> resB = res.select("b").orderBy("b").distinct();
            List<Row> lstB = resB.collectAsList();

            Assertions.assertFalse(lst.get(0).getBoolean(0)); // _raw IS NOT json
            Assertions.assertTrue(lstB.get(0).getBoolean(0)); // json_field IS json
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalJsonObjectThrowsNotImplemented() {
        String q = "index=index_A | eval a=json_object(\"name\", \"test_name\")";
        String testFile = "src/test/resources/eval_test_json*.jsonl";

        UnsupportedOperationException exception = this.streamingTestUtil
                .performThrowingDPLTest(UnsupportedOperationException.class, q, testFile, ds -> {
                });
        Assertions.assertEquals("eval json_object not supported yet", exception.getMessage());
    }

    // Test spath() with JSON
    @Test
    public void parseEvalSpathJSONCatalystTest() {
        String q = "index=index_A | eval a=spath(json_field, \"name\") | eval b=spath(json_field,\"invalid_spath\")";
        String testFile = "src/test/resources/eval_test_json*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("json_field", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("xml_field", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("b", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a"); //.orderBy("a").distinct();
            List<Row> lst = resA.collectAsList();

            // Get column 'b'
            Dataset<Row> resB = res.select("b").orderBy("b").distinct();
            List<Row> lstB = resB.collectAsList();

            Assertions.assertEquals("John A", lst.get(0).getString(0));
            Assertions.assertEquals("John", lst.get(1).getString(0));
            Assertions.assertEquals("John B", lst.get(2).getString(0));
            Assertions.assertEquals("John C", lst.get(3).getString(0));
            Assertions.assertEquals("John D", lst.get(4).getString(0));
            Assertions.assertEquals("John E", lst.get(5).getString(0));
            Assertions.assertEquals("John F", lst.get(6).getString(0));
            Assertions.assertEquals("John G", lst.get(7).getString(0));
            Assertions.assertEquals("John H", lst.get(8).getString(0));

            Assertions.assertEquals(null, lstB.get(0).getString(0));
        });
    }

    // Test spath() with XML
    @Test
    public void parseEvalSpathXMLCatalystTest() {
        String q = "index=index_A | eval a=spath(xml_field, \"people.person.name\")";
        String testFile = "src/test/resources/eval_test_json*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("json_field", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("xml_field", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema

            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<Row> lst = resA.collectAsList();

            Assertions.assertEquals(1, lst.size());
            Assertions.assertEquals("John", lst.get(0).getString(0));
        });
    }

    // Test eval method exact()
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalExactCatalystTest() {
        String q = "index=index_A | eval a=8.250 * 0.2 | eval b=exact(8.250 * 0.2)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("b", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<Row> lst = resA.collectAsList();

            // Get column 'b'
            Dataset<Row> resB = res.select("b").orderBy("b").distinct();
            List<Row> lstB = resB.collectAsList();

            // with and without exact() should be the same
            Assertions.assertEquals(lst, lstB);
        });
    }

    // Test eval method searchmatch()
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalSearchmatchCatalystTest() {
        String q = "index=index_A | eval test=searchmatch(\"index=index_A\") | eval test2=searchmatch(\"index=index_B\") | eval test3=searchmatch(\"offset<10 index=index_A sourcetype=a*\")";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("test", DataTypes.BooleanType, false, new MetadataBuilder().build()),
                    new StructField("test2", DataTypes.BooleanType, false, new MetadataBuilder().build()),
                    new StructField("test3", DataTypes.BooleanType, false, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'test'
            final Dataset<Row> resA = res.select("test").orderBy("offset");
            final List<Row> lstA = resA.collectAsList();

            // Get column 'test2'
            final Dataset<Row> resB = res.select("test2").orderBy("offset");
            final List<Row> lstB = resB.collectAsList();

            // Get column 'test3', values with offset < 4 are TRUE, otherwise FALSE
            final Dataset<Row> resC = res.select("test3").orderBy("offset");
            final List<Row> lstC = resC.collectAsList();

            // assert that all rows are kept
            Assertions.assertEquals(19, lstA.size());
            Assertions.assertEquals(19, lstB.size());
            Assertions.assertEquals(19, lstC.size());

            int loopCount = 0;
            for (int i = 0; i < lstA.size(); i++) {
                // eval test results in all TRUE
                Assertions.assertTrue(lstA.get(i).getBoolean(0));
                // eval test2 results in all FALSE
                Assertions.assertFalse(lstB.get(i).getBoolean(0));

                // eval test3, values between i=0..6 are TRUE, otherwise FALSE
                if (i < 6) {
                    Assertions.assertTrue(lstC.get(i).getBoolean(0));
                }
                else {
                    Assertions.assertFalse(lstC.get(i).getBoolean(0));
                }
                loopCount++;
            }
            Assertions.assertEquals(19, loopCount);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalSearchmatchImplicitRawCatalystTest() {
        String q = "index=index_A | eval test=searchmatch(\"*cOmPuter02.example.com*\")";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("test", DataTypes.BooleanType, false, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'test'
            final Dataset<Row> resA = res.select("_raw", "test").orderBy("offset");
            final List<Row> lst = resA.collectAsList();

            // assert that all rows are kept
            Assertions.assertEquals(19, lst.size());

            // check that _raw column contains the expected string, and it matches the result of searchmatch
            int loopCount = 0;
            for (Row r : lst) {
                Assertions
                        .assertEquals(r.getString(0).toLowerCase().contains("computer02.example.com"), r.getBoolean(1));
                loopCount++;
            }
            Assertions.assertEquals(19, loopCount);
        });
    }

    // Test eval now() and time()
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEval_Now_Time_CatalystTest() {
        String q = " index=index_A | eval a=now() | eval b=time()";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.LongType, false, new MetadataBuilder().build()),
                    new StructField("b", DataTypes.StringType, false, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("a").distinct();
            List<Row> lst = resA.collectAsList();

            // Get column 'b'
            Dataset<Row> resB = res.select("b").orderBy("b").distinct();
            List<Row> lstB = resB.collectAsList();

            // the current time will be slightly off so make sure it's close enough
            long timeInSec = System.currentTimeMillis() / 1000L;
            boolean isOk = timeInSec - 5L <= lst.get(0).getLong(0) && timeInSec + 5L >= lst.get(0).getLong(0);

            // Make sure the result of time() is in format 0000000000.000000 with regex
            Pattern p = Pattern.compile("\\d+\\.\\d{6}");
            Matcher m = p.matcher(lstB.get(0).getString(0));

            Assertions.assertTrue(isOk);
            Assertions.assertTrue(m.matches());
        });
    }

    // Test that eval arithmetics only works for Strings with the + operator
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void parseEvalArithmeticsWithStringTest() {
        Exception exceptionMinus = Assertions.assertThrows(IllegalArgumentException.class, () -> {
            new EvalArithmetic().call("string", "-", "string");
        });

        Exception exceptionMultiply = Assertions.assertThrows(IllegalArgumentException.class, () -> {
            new EvalArithmetic().call("string", "*", "string");
        });

        Exception exceptionDivide = Assertions.assertThrows(IllegalArgumentException.class, () -> {
            new EvalArithmetic().call("string", "/", "string");
        });

        Exception exceptionRemainder = Assertions.assertThrows(IllegalArgumentException.class, () -> {
            new EvalArithmetic().call("string", "%", "string");
        });

        String expectedMessage = "Eval arithmetics only allow Strings for the + operator.";

        Assertions.assertEquals(expectedMessage, exceptionMinus.getMessage());
        Assertions.assertEquals(expectedMessage, exceptionMultiply.getMessage());
        Assertions.assertEquals(expectedMessage, exceptionDivide.getMessage());
        Assertions.assertEquals(expectedMessage, exceptionRemainder.getMessage());
    }

    // Test that eval arithmetic + operation concatenates Strings
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testConcatenatingStringsWithEvalArithmetics() {
        String q = "index=index_A | eval a=offset+\"string\"";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            final Dataset<Row> resA = res.select("a").orderBy("offset");
            final List<Row> lst = resA.collectAsList();

            // assert that all rows are kept
            Assertions.assertEquals(19, lst.size());

            int executedLoops = 0;
            // Start from i = 3 because there are multiple 1's in offset
            for (int i = 1; i < 17; i++) {
                Assertions.assertEquals(i + "string", lst.get(i + 2).getString(0));
                executedLoops++;
            }
            Assertions.assertEquals(16, executedLoops);
        });
    }

    // Tests whether eval arithmetics work after spath
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalMinusArithmeticAfterSpath() {
        String query = "index=index_A | spath path= json | eval a = json - 1";
        //String schema = "StructType(StructField(_raw,StringType,true),StructField(_time,TimestampType,true),StructField(host,StringType,true),StructField(id,LongType,true),StructField(index,StringType,true),StructField(offset,LongType,true),StructField(partition,StringType,true),StructField(source,StringType,true),StructField(sourcetype,StringType,true),StructField(json,StringType,true),StructField(a,StringType,true))";
        String testFile = "src/test/resources/spath/spathTransformationTest_numeric1*.jsonl";

        streamingTestUtil.performDPLTest(query, testFile, ds -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("id", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("json", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, ds.schema()); //check schema
            //Assertions.assertEquals(schema, ds.schema().toString());
            List<String> a = ds
                    .select("a")
                    .orderBy("id")
                    .collectAsList()
                    .stream()
                    .map(r -> r.getAs(0).toString())
                    .collect(Collectors.toList());
            List<String> expected = new ArrayList<>(Arrays.asList("0", "1", "2", "3", "4", "5", "6", "7", "8", "9"));
            Assertions.assertEquals(expected, a);
        });
    }

    // Tests whether eval arithmetics work after spath
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalPlusArithmeticAfterSpath() {
        String query = "index=index_A | spath path= json | eval a = json + 1";
        String testFile = "src/test/resources/spath/spathTransformationTest_numeric1*.jsonl";

        streamingTestUtil.performDPLTest(query, testFile, ds -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("id", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("json", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, ds.schema()); //check schema
            List<String> a = ds
                    .select("a")
                    .orderBy("id")
                    .collectAsList()
                    .stream()
                    .map(r -> r.getAs(0).toString())
                    .collect(Collectors.toList());
            List<String> expected = new ArrayList<>(Arrays.asList("2", "3", "4", "5", "6", "7", "8", "9", "10", "11"));
            Assertions.assertEquals(expected, a);
        });
    }

    // Tests whether eval arithmetics work after spath
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalDivideArithmeticAfterSpath() {
        String query = "index=index_A | spath path= json | eval a = json / 2";
        String testFile = "src/test/resources/spath/spathTransformationTest_numeric1*.jsonl";

        streamingTestUtil.performDPLTest(query, testFile, ds -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("id", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("json", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, ds.schema()); //check schema
            List<String> a = ds
                    .select("a")
                    .orderBy("id")
                    .collectAsList()
                    .stream()
                    .map(r -> r.getAs(0).toString())
                    .collect(Collectors.toList());
            List<String> expected = new ArrayList<>(
                    Arrays.asList("0.5", "1", "1.5", "2", "2.5", "3", "3.5", "4", "4.5", "5")
            );
            Assertions.assertEquals(expected, a);
        });
    }

    // Tests whether eval arithmetics work after spath
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalDivideArithmeticPrecisionAfterSpath() {
        String query = "index=index_A | spath path= json | eval a = json / 3";
        String testFile = "src/test/resources/spath/spathTransformationTest_numeric1*.jsonl";

        streamingTestUtil.performDPLTest(query, testFile, ds -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("id", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("json", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, ds.schema()); //check schema
            List<String> a = ds
                    .select("a")
                    .orderBy("id")
                    .collectAsList()
                    .stream()
                    .map(r -> r.getAs(0).toString())
                    .collect(Collectors.toList());
            List<String> expected = new ArrayList<>(
                    Arrays
                            .asList(
                                    "0.3333333", "0.6666667", "1", "1.3333333", "1.6666667", "2", "2.3333333",
                                    "2.6666667", "3", "3.3333333"
                            )
            );
            Assertions.assertEquals(expected, a);
        });
    }

    // Tests whether eval arithmetics work after spath
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalMultiplyArithmeticAfterSpath() {
        String query = "index=index_A | spath path= json | eval a = json * 5";
        String testFile = "src/test/resources/spath/spathTransformationTest_numeric1*.jsonl";

        streamingTestUtil.performDPLTest(query, testFile, ds -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("id", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("json", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, ds.schema()); //check schema
            List<String> a = ds
                    .select("a")
                    .orderBy("id")
                    .collectAsList()
                    .stream()
                    .map(r -> r.getAs(0).toString())
                    .collect(Collectors.toList());
            List<String> expected = new ArrayList<>(
                    Arrays.asList("5", "10", "15", "20", "25", "30", "35", "40", "45", "50")
            );
            Assertions.assertEquals(expected, a);
        });
    }

    // Tests whether eval arithmetics work after spath
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalModulusArithmeticAfterSpath() {
        String query = "index=index_A | spath path= json | eval a = json % 2";
        String testFile = "src/test/resources/spath/spathTransformationTest_numeric1*.jsonl";

        streamingTestUtil.performDPLTest(query, testFile, ds -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("id", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("json", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, ds.schema()); //check schema
            List<String> a = ds
                    .select("a")
                    .orderBy("id")
                    .collectAsList()
                    .stream()
                    .map(r -> r.getAs(0).toString())
                    .collect(Collectors.toList());
            List<String> expected = new ArrayList<>(Arrays.asList("1", "0", "1", "0", "1", "0", "1", "0", "1", "0"));
            Assertions.assertEquals(expected, a);
        });
    }

    // Eval comparisons with mixed types (string and number) isn't allowed and should throw an exception
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void evalOperationExceptionTest() {
        Exception exception = Assertions.assertThrows(IllegalArgumentException.class, () -> {
            new EvalOperation().call("string", DPLLexer.EVAL_LANGUAGE_MODE_GT, 4);
        });
        Exception exception2 = Assertions.assertThrows(IllegalArgumentException.class, () -> {
            new EvalOperation().call(0, DPLLexer.EVAL_LANGUAGE_MODE_EQ, "string");
        });
        Assertions.assertDoesNotThrow(() -> {
            new EvalOperation().call(5, DPLLexer.EVAL_LANGUAGE_MODE_EQ, 4.5);
        });
        Assertions.assertDoesNotThrow(() -> {
            new EvalOperation().call("string", DPLLexer.EVAL_LANGUAGE_MODE_EQ, "another string");
        });

        String expectedMessage = "Eval comparisons only allow using two numbers or two strings.";
        Assertions.assertEquals(expectedMessage, exception.getMessage());
        Assertions.assertEquals(expectedMessage, exception2.getMessage());
    }

    // Tests EvalOperation equals
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void evalOperationEqTest() {
        String query = "index=index_A | eval a = if(offset == 1, \"true\", \"false\") | eval b = if(sourcetype == \"A:X:0\", \"true\", \"false\")";
        String testFile = "src/test/resources/eval_test_data1*.jsonl";

        streamingTestUtil.performDPLTest(query, testFile, ds -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.createArrayType(DataTypes.StringType, true), true, new MetadataBuilder().build()), new StructField("b", DataTypes.createArrayType(DataTypes.StringType, true), true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, ds.schema()); //check schema
            List<String> resA = ds
                    .select("a")
                    .orderBy("offset")
                    .collectAsList()
                    .stream()
                    .map(r -> r.getList(0).get(0).toString())
                    .collect(Collectors.toList());
            List<String> resB = ds
                    .select("b")
                    .orderBy("_time")
                    .collectAsList()
                    .stream()
                    .map(r -> r.getList(0).get(0).toString())
                    .collect(Collectors.toList());

            List<String> expectedA = Arrays
                    .asList(
                            "true", "true", "true", "true", "false", "false", "false", "false", "false", "false",
                            "false", "false", "false", "false", "false", "false", "false", "false", "false"
                    );
            List<String> expectedB = Arrays
                    .asList(
                            "true", "true", "true", "false", "false", "false", "false", "false", "false", "false",
                            "false", "false", "false", "false", "false", "false", "false", "false", "false"
                    );

            Assertions.assertEquals(19, resA.size());
            Assertions.assertEquals(19, resB.size());
            Assertions.assertEquals(resA, expectedA);
            Assertions.assertEquals(resB, expectedB);
        });
    }

    // Tests EvalOperation not equals
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void evalOperationNeqTest() {
        String query = "index=index_A | eval a = if(offset != 1, \"true\", \"false\") | eval b = if(sourcetype != \"A:X:0\", \"true\", \"false\")";
        String testFile = "src/test/resources/eval_test_data1*.jsonl";

        streamingTestUtil.performDPLTest(query, testFile, ds -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.createArrayType(DataTypes.StringType, true), true, new MetadataBuilder().build()), new StructField("b", DataTypes.createArrayType(DataTypes.StringType, true), true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, ds.schema()); //check schema
            List<String> resA = ds
                    .select("a")
                    .orderBy("offset")
                    .collectAsList()
                    .stream()
                    .map(r -> r.getList(0).get(0).toString())
                    .collect(Collectors.toList());
            List<String> resB = ds
                    .select("b")
                    .orderBy("_time")
                    .collectAsList()
                    .stream()
                    .map(r -> r.getList(0).get(0).toString())
                    .collect(Collectors.toList());

            List<String> expectedA = Arrays
                    .asList(
                            "false", "false", "false", "false", "true", "true", "true", "true", "true", "true", "true",
                            "true", "true", "true", "true", "true", "true", "true", "true"
                    );
            List<String> expectedB = Arrays
                    .asList(
                            "false", "false", "false", "true", "true", "true", "true", "true", "true", "true", "true",
                            "true", "true", "true", "true", "true", "true", "true", "true"
                    );

            Assertions.assertEquals(19, resA.size());
            Assertions.assertEquals(19, resB.size());
            Assertions.assertEquals(resA, expectedA);
            Assertions.assertEquals(resB, expectedB);
        });
    }

    // Tests EvalOperation greater than
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void evalOperationGtTest() {
        String query = "index=index_A | eval a = if(offset > 1, \"true\", \"false\") | eval b = if(sourcetype > \"A:X:0\", \"true\", \"false\")";
        String testFile = "src/test/resources/eval_test_data1*.jsonl";

        streamingTestUtil.performDPLTest(query, testFile, ds -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.createArrayType(DataTypes.StringType, true), true, new MetadataBuilder().build()), new StructField("b", DataTypes.createArrayType(DataTypes.StringType, true), true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, ds.schema()); //check schema
            final List<String> resA = ds
                    .select("a")
                    .orderBy("offset")
                    .collectAsList()
                    .stream()
                    .map(r -> r.getList(0).get(0).toString())
                    .collect(Collectors.toList());
            final List<String> resB = ds
                    .select("b")
                    .orderBy("_time")
                    .collectAsList()
                    .stream()
                    .map(r -> r.getList(0).get(0).toString())
                    .collect(Collectors.toList());

            final List<String> expectedA = Arrays
                    .asList(
                            "false", "false", "false", "false", "true", "true", "true", "true", "true", "true", "true",
                            "true", "true", "true", "true", "true", "true", "true", "true"
                    );
            final List<String> expectedB = Arrays
                    .asList(
                            "false", "false", "false", "true", "true", "true", "true", "true", "true", "true", "true",
                            "true", "true", "true", "true", "true", "true", "true", "true"
                    );

            Assertions.assertEquals(19, resA.size());
            Assertions.assertEquals(19, resB.size());
            Assertions.assertEquals(resA, expectedA);
            Assertions.assertEquals(resB, expectedB);
        });
    }

    // Tests EvalOperation greater than or equal to
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void evalOperationGteTest() {
        String query = "index=index_A | eval a = if(offset >= 2, \"true\", \"false\") | eval b = if(sourcetype >= \"b:X:0\", \"true\", \"false\")";
        String testFile = "src/test/resources/eval_test_data1*.jsonl";

        streamingTestUtil.performDPLTest(query, testFile, ds -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.createArrayType(DataTypes.StringType, true), true, new MetadataBuilder().build()), new StructField("b", DataTypes.createArrayType(DataTypes.StringType, true), true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, ds.schema()); //check schema
            final List<String> resA = ds
                    .select("a")
                    .orderBy("offset")
                    .collectAsList()
                    .stream()
                    .map(r -> r.getList(0).get(0).toString())
                    .collect(Collectors.toList());
            final List<String> resB = ds
                    .select("b")
                    .orderBy("_time")
                    .collectAsList()
                    .stream()
                    .map(r -> r.getList(0).get(0).toString())
                    .collect(Collectors.toList());

            final List<String> expectedA = Arrays
                    .asList(
                            "false", "false", "false", "false", "true", "true", "true", "true", "true", "true", "true",
                            "true", "true", "true", "true", "true", "true", "true", "true"
                    );
            final List<String> expectedB = Arrays
                    .asList(
                            "false", "false", "false", "true", "true", "true", "true", "true", "true", "true", "true",
                            "true", "true", "true", "true", "false", "false", "false", "false"
                    );

            Assertions.assertEquals(19, resA.size());
            Assertions.assertEquals(19, resB.size());
            Assertions.assertEquals(resA, expectedA);
            Assertions.assertEquals(resB, expectedB);
        });
    }

    // Tests EvalOperation less than
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void evalOperationLtTest() {
        String query = "index=index_A | eval a = if(offset < 2, \"true\", \"false\") | eval b = if(sourcetype < \"b:X:0\", \"true\", \"false\")";
        String testFile = "src/test/resources/eval_test_data1*.jsonl";

        streamingTestUtil.performDPLTest(query, testFile, ds -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.createArrayType(DataTypes.StringType, true), true, new MetadataBuilder().build()), new StructField("b", DataTypes.createArrayType(DataTypes.StringType, true), true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, ds.schema()); //check schema
            final List<String> resA = ds
                    .select("a")
                    .orderBy("offset")
                    .collectAsList()
                    .stream()
                    .map(r -> r.getList(0).get(0).toString())
                    .collect(Collectors.toList());
            final List<String> resB = ds
                    .select("b")
                    .orderBy("_time")
                    .collectAsList()
                    .stream()
                    .map(r -> r.getList(0).get(0).toString())
                    .collect(Collectors.toList());

            final List<String> expectedA = Arrays
                    .asList(
                            "true", "true", "true", "true", "false", "false", "false", "false", "false", "false",
                            "false", "false", "false", "false", "false", "false", "false", "false", "false"
                    );
            final List<String> expectedB = Arrays
                    .asList(
                            "true", "true", "true", "false", "false", "false", "false", "false", "false", "false",
                            "false", "false", "false", "false", "false", "true", "true", "true", "true"
                    );

            Assertions.assertEquals(19, resA.size());
            Assertions.assertEquals(19, resB.size());
            Assertions.assertEquals(resA, expectedA);
            Assertions.assertEquals(resB, expectedB);
        });
    }

    // Tests EvalOperation less than or equal to
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void evalOperationLteTest() {
        String query = "index=index_A | eval a = if(offset <= 2, \"true\", \"false\") | eval b = if(sourcetype <= \"b:X:0\", \"true\", \"false\")";
        String testFile = "src/test/resources/eval_test_data1*.jsonl";

        streamingTestUtil.performDPLTest(query, testFile, ds -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.createArrayType(DataTypes.StringType, true), true, new MetadataBuilder().build()), new StructField("b", DataTypes.createArrayType(DataTypes.StringType, true), true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, ds.schema()); //check schema
            final List<String> resA = ds
                    .select("a")
                    .orderBy("offset")
                    .collectAsList()
                    .stream()
                    .map(r -> r.getList(0).get(0).toString())
                    .collect(Collectors.toList());
            final List<String> resB = ds
                    .select("b")
                    .orderBy("_time")
                    .collectAsList()
                    .stream()
                    .map(r -> r.getList(0).get(0).toString())
                    .collect(Collectors.toList());

            final List<String> expectedA = Arrays
                    .asList(
                            "true", "true", "true", "true", "true", "false", "false", "false", "false", "false",
                            "false", "false", "false", "false", "false", "false", "false", "false", "false"
                    );
            final List<String> expectedB = Arrays
                    .asList(
                            "true", "true", "true", "true", "true", "true", "false", "false", "false", "false", "false",
                            "false", "false", "false", "false", "true", "true", "true", "true"
                    );

            Assertions.assertEquals(19, resA.size());
            Assertions.assertEquals(19, resB.size());
            Assertions.assertEquals(resA, expectedA);
            Assertions.assertEquals(resB, expectedB);
        });
    }

    // Tests EvalOperation after spath (spath makes all data into String)
    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void evalAfterSpath_ComparisonTest() {
        String query = "index=index_A | spath path= json | eval a= json > 40";
        String testFile = "src/test/resources/spath/spathTransformationTest_numeric2*.jsonl";

        streamingTestUtil.performDPLTest(query, testFile, ds -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("id", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("json", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.BooleanType, true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, ds.schema()); //check schema
            List<String> a = ds
                    .select("a")
                    .orderBy("offset")
                    .collectAsList()
                    .stream()
                    .map(r -> r.getAs(0).toString())
                    .collect(Collectors.toList());
            List<String> expected = new ArrayList<>(
                    Arrays.asList("false", "false", "false", "false", "true", "true", "true", "true", "true", "true")
            );

            Assertions.assertEquals(expected, a);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void evalFieldWithDoubleQuotes() {
        String query = "index=index_A | eval \"quotedField\" = \"string\"";
        String schema = "StructType(StructField(_raw,StringType,true),StructField(_time,TimestampType,true),StructField(host,StringType,true),StructField(id,LongType,true),StructField(index,StringType,true),StructField(offset,LongType,true),StructField(partition,StringType,true),StructField(source,StringType,true),StructField(sourcetype,StringType,true),StructField(quotedField,StringType,false))";
        String testFile = "src/test/resources/spath/spathTransformationTest_numeric2*.jsonl";

        streamingTestUtil.performDPLTest(query, testFile, ds -> {
            Assertions.assertEquals(schema, ds.schema().toString());
            Row r = ds.select("quotedField").distinct().first();

            Assertions.assertEquals("string", r.getAs(0));
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void evalFieldWithSingleQuotes() {
        String query = "index=index_A | eval 'quotedField' = \"string\"";
        String schema = "StructType(StructField(_raw,StringType,true),StructField(_time,TimestampType,true),StructField(host,StringType,true),StructField(id,LongType,true),StructField(index,StringType,true),StructField(offset,LongType,true),StructField(partition,StringType,true),StructField(source,StringType,true),StructField(sourcetype,StringType,true),StructField(quotedField,StringType,false))";
        String testFile = "src/test/resources/spath/spathTransformationTest_numeric2*.jsonl";

        streamingTestUtil.performDPLTest(query, testFile, ds -> {
            Assertions.assertEquals(schema, ds.schema().toString());
            Row r = ds.select("quotedField").distinct().first();

            Assertions.assertEquals("string", r.getAs(0));
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalMatchNullsOnlySubject() {
        String q = "index=index_A  | eval a=null() | eval b=if(match(a,\"3\"),1,0)";
        String testFile = "src/test/resources/eval_test_ips*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("ip", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("b", DataTypes.createArrayType(DataTypes.StringType, true), true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("b").orderBy("offset");
            List<String> lst = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getList(0).get(0).toString())
                    .collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(3, lst.size());
            // Compare values to expected
            List<String> expectedLst = Arrays.asList("0", "0", "0");

            Assertions.assertEquals(expectedLst, lst);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testEvalMatchSubjectWithSomeNUlls() {
        String q = "index=index_A | eval a=if(match(sourcetype,\"X\"),1,0)";
        String testFile = "src/test/resources/eval_test_ips*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_raw", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("host", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("index", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("ip", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("offset", DataTypes.LongType, true, new MetadataBuilder().build()),
                    new StructField("partition", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("source", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("sourcetype", DataTypes.StringType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.createArrayType(DataTypes.StringType, true), true, new MetadataBuilder().build())
            });
            Assertions.assertEquals(expectedSchema, res.schema()); //check schema
            // Get column 'a'
            Dataset<Row> resA = res.select("a").orderBy("offset");
            List<String> lst = resA
                    .collectAsList()
                    .stream()
                    .map(r -> r.getList(0).get(0).toString())
                    .collect(Collectors.toList());

            // we should get the same amount of values back as we put in
            Assertions.assertEquals(3, lst.size());
            // Compare values to expected
            List<String> expectedLst = Arrays.asList("1", "1", "0");

            Assertions.assertEquals(expectedLst, lst);
        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testHypotOneInputValueThrowsException() {
        final String query = "index=index_A | eval a = hypot(2)";
        String testFile = "src/test/resources/eval_test_ips*.jsonl";
        IllegalArgumentException e = this.streamingTestUtil
                .performThrowingDPLTest(IllegalArgumentException.class, query, testFile, ds -> {
                });
        Assertions
                .assertEquals(
                        "Invalid input values for hypot() function, numerical values for X and Y are expected.",
                        e.getMessage()
                );
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testHypotMissingInputValuesThrowsException() {
        final String query = "index=index_A | eval a = hypot()";
        String testFile = "src/test/resources/eval_test_ips*.jsonl";
        IllegalArgumentException e = this.streamingTestUtil
                .performThrowingDPLTest(IllegalArgumentException.class, query, testFile, ds -> {
                });
        Assertions
                .assertEquals(
                        "Invalid input values for hypot() function, numerical values for X and Y are expected.",
                        e.getMessage()
                );
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testHypotWithNumericalStrings() {
        String q = "| makeresults | eval a = \"2\" | eval b = \"4\" | eval c=hypot(a, b)";
        String testFile = "src/test/resources/eval_test_data1*.jsonl"; // * to make the path into a directory path

        streamingTestUtil.performDPLTest(q, testFile, res -> {
            final StructType expectedSchema = new StructType(new StructField[] {
                    new StructField("_time", DataTypes.TimestampType, true, new MetadataBuilder().build()),
                    new StructField("a", DataTypes.StringType, false, new MetadataBuilder().build()),
                    new StructField("b", DataTypes.StringType, false, new MetadataBuilder().build()),
                    new StructField("c", DataTypes.DoubleType, true, new MetadataBuilder().build())
            });

            Assertions.assertEquals(expectedSchema, res.schema());

            // Get column 'c'
            final Dataset<Row> resC = res.select("c");
            final List<Double> lstC = resC
                    .collectAsList()
                    .stream()
                    .map(r -> r.getDouble(0))
                    .collect(Collectors.toList());

            Assertions.assertEquals(1, lstC.size());
            Assertions.assertEquals(4.47213595499958, lstC.get(0));

        });
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testHypotWithNonNumericalStringXinputValueThrowsException() {
        final String query = "index=index_A | eval a = hypot(\"Xstring\", 2)";
        String testFile = "src/test/resources/eval_test_ips*.jsonl";
        Throwable e = new RootCause(
                this.streamingTestUtil.performThrowingDPLTest(StreamingQueryException.class, query, testFile, ds -> {
                })
        ).exception();
        Assertions
                .assertEquals(
                        "Invalid input values for hypot() function, numerical values for X and Y are expected. Non-numerical string <[Xstring]> cannot be converted to Double.",
                        e.getMessage()
                );
    }

    @Test
    @DisabledIfSystemProperty(
            named = "skipSparkTest",
            matches = "true"
    )
    public void testHypotWithNonNumericalStringYinputValueThrowsException() {
        final String query = "index=index_A | eval a = hypot(2, \"Ystring\")";
        String testFile = "src/test/resources/eval_test_ips*.jsonl";
        Throwable e = new RootCause(
                this.streamingTestUtil.performThrowingDPLTest(StreamingQueryException.class, query, testFile, ds -> {
                })
        ).exception();

        Assertions
                .assertEquals(
                        "Invalid input values for hypot() function, numerical values for X and Y are expected. Non-numerical string <[Ystring]> cannot be converted to Double.",
                        e.getMessage()
                );
    }

}
