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

import com.teragrep.pth_10.datasources.ConstructStreamConfig;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import jakarta.json.Json;
import jakarta.json.JsonObject;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

public final class ConstructStreamConfigTest {

    @Test
    public void testWithValuesPresent() {
        final Map<String, Object> configMap = new HashMap<>();
        configMap.put("dpl.pth_06.partitions", "partitions");
        configMap.put("fs.s3a.endpoint", "endpoint");
        configMap.put("dpl.pth_06.archive.db.username", "username");
        configMap.put("dpl.pth_06.archive.db.password", "password");
        configMap.put("dpl.pth_06.archive.db.url", "url");
        configMap.put("dpl.pth_06.archive.db.streamdb.name", "name");
        configMap.put("dpl.pth_06.archive.db.journaldb.name", "name");
        configMap.put("dpl.pth_06.archive.db.hideDatabaseExceptions", "hideDatabaseExceptions");
        configMap.put("dpl.pth_06.archive.s3.skipNonRFC5424Files", "skipNonRFC5424Files");

        final Config config = ConfigFactory.parseMap(configMap);

        final ConstructStreamConfig constructStreamConfig = new ConstructStreamConfig(config);

        final JsonObject expected = Json
                .createObjectBuilder()
                .add("dpl.pth_06.partitions", "partitions")
                .add("fs.s3a.endpoint", "endpoint")
                .add("dpl.pth_06.archive.db.username", "username")
                .add("dpl.pth_06.archive.db.password", "***")
                .add("dpl.pth_06.archive.db.url", "url")
                .add("dpl.pth_06.archive.db.streamdb.name", "name")
                .add("dpl.pth_06.archive.db.journaldb.name", "name")
                .add("dpl.pth_06.archive.db.hideDatabaseExceptions", "hideDatabaseExceptions")
                .add("dpl.pth_06.archive.s3.skipNonRFC5424Files", "skipNonRFC5424Files")
                .build();

        Assertions.assertEquals(expected, constructStreamConfig.asJsonObject());
    }

    @Test
    public void testWithEmptyPassword() {
        final Map<String, Object> configMap = new HashMap<>();
        configMap.put("dpl.pth_06.partitions", "partitions");
        configMap.put("fs.s3a.endpoint", "endpoint");
        configMap.put("dpl.pth_06.archive.db.username", "username");
        configMap.put("dpl.pth_06.archive.db.password", "");
        configMap.put("dpl.pth_06.archive.db.url", "url");
        configMap.put("dpl.pth_06.archive.db.streamdb.name", "name");
        configMap.put("dpl.pth_06.archive.db.journaldb.name", "name");
        configMap.put("dpl.pth_06.archive.db.hideDatabaseExceptions", "hideDatabaseExceptions");
        configMap.put("dpl.pth_06.archive.s3.skipNonRFC5424Files", "skipNonRFC5424Files");

        final Config config = ConfigFactory.parseMap(configMap);

        final ConstructStreamConfig constructStreamConfig = new ConstructStreamConfig(config);

        final JsonObject expected = Json
                .createObjectBuilder()
                .add("dpl.pth_06.partitions", "partitions")
                .add("fs.s3a.endpoint", "endpoint")
                .add("dpl.pth_06.archive.db.username", "username")
                .add("dpl.pth_06.archive.db.password", "")
                .add("dpl.pth_06.archive.db.url", "url")
                .add("dpl.pth_06.archive.db.streamdb.name", "name")
                .add("dpl.pth_06.archive.db.journaldb.name", "name")
                .add("dpl.pth_06.archive.db.hideDatabaseExceptions", "hideDatabaseExceptions")
                .add("dpl.pth_06.archive.s3.skipNonRFC5424Files", "skipNonRFC5424Files")
                .build();

        Assertions.assertEquals(expected, constructStreamConfig.asJsonObject());
    }

    @Test
    public void testWithNullPassword() {
        final Map<String, Object> configMap = new HashMap<>();
        configMap.put("dpl.pth_06.partitions", "partitions");
        configMap.put("fs.s3a.endpoint", "endpoint");
        configMap.put("dpl.pth_06.archive.db.username", "username");
        configMap.put("dpl.pth_06.archive.db.password", null);
        configMap.put("dpl.pth_06.archive.db.url", "url");
        configMap.put("dpl.pth_06.archive.db.streamdb.name", "name");
        configMap.put("dpl.pth_06.archive.db.journaldb.name", "name");
        configMap.put("dpl.pth_06.archive.db.hideDatabaseExceptions", "hideDatabaseExceptions");
        configMap.put("dpl.pth_06.archive.s3.skipNonRFC5424Files", "skipNonRFC5424Files");

        final Config config = ConfigFactory.parseMap(configMap);

        final ConstructStreamConfig constructStreamConfig = new ConstructStreamConfig(config);

        final JsonObject expected = Json
                .createObjectBuilder()
                .add("dpl.pth_06.partitions", "partitions")
                .add("fs.s3a.endpoint", "endpoint")
                .add("dpl.pth_06.archive.db.username", "username")
                .add("dpl.pth_06.archive.db.password", "<missing configuration>")
                .add("dpl.pth_06.archive.db.url", "url")
                .add("dpl.pth_06.archive.db.streamdb.name", "name")
                .add("dpl.pth_06.archive.db.journaldb.name", "name")
                .add("dpl.pth_06.archive.db.hideDatabaseExceptions", "hideDatabaseExceptions")
                .add("dpl.pth_06.archive.s3.skipNonRFC5424Files", "skipNonRFC5424Files")
                .build();

        Assertions.assertEquals(expected, constructStreamConfig.asJsonObject());
    }

    @Test
    public void testWithMissingValue() {
        final Map<String, Object> configMap = new HashMap<>();
        configMap.put("dpl.pth_06.partitions", "partitions");
        configMap.put("fs.s3a.endpoint", "endpoint");
        configMap.put("dpl.pth_06.archive.db.username", "username");
        // password config missing
        configMap.put("dpl.pth_06.archive.db.url", "url");
        configMap.put("dpl.pth_06.archive.db.streamdb.name", "name");
        configMap.put("dpl.pth_06.archive.db.journaldb.name", "name");
        configMap.put("dpl.pth_06.archive.db.hideDatabaseExceptions", "hideDatabaseExceptions");
        configMap.put("dpl.pth_06.archive.s3.skipNonRFC5424Files", "skipNonRFC5424Files");

        final Config config = ConfigFactory.parseMap(configMap);

        final ConstructStreamConfig constructStreamConfig = new ConstructStreamConfig(config);

        final JsonObject expected = Json
                .createObjectBuilder()
                .add("dpl.pth_06.partitions", "partitions")
                .add("fs.s3a.endpoint", "endpoint")
                .add("dpl.pth_06.archive.db.username", "username")
                .add("dpl.pth_06.archive.db.password", "<missing configuration>")
                .add("dpl.pth_06.archive.db.url", "url")
                .add("dpl.pth_06.archive.db.streamdb.name", "name")
                .add("dpl.pth_06.archive.db.journaldb.name", "name")
                .add("dpl.pth_06.archive.db.hideDatabaseExceptions", "hideDatabaseExceptions")
                .add("dpl.pth_06.archive.s3.skipNonRFC5424Files", "skipNonRFC5424Files")
                .build();

        Assertions.assertEquals(expected, constructStreamConfig.asJsonObject());
    }

    @Test
    public void testEqualsContract() {
        EqualsVerifier.forClass(ConstructStreamConfig.class).verify();
    }
}
