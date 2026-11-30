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
package com.teragrep.pth_10.datasources;

import com.teragrep.pth_10.Jsonable;
import com.typesafe.config.Config;
import jakarta.json.Json;
import jakarta.json.JsonObject;

import java.util.Objects;

public final class ConstructStreamConfig implements Jsonable {

    private final Config config;

    public ConstructStreamConfig(final Config config) {
        this.config = config;
    }

    @Override
    public JsonObject asJsonObject() {
        final String partitions;
        if (config.hasPath("dpl.pth_06.partitions")) {
            partitions = config.getString("dpl.pth_06.partitions");
        }
        else {
            partitions = "<missing configuration>";
        }

        final String endpoint;
        if (config.hasPath("fs.s3a.endpoint")) {
            endpoint = config.getString("fs.s3a.endpoint");
        }
        else {
            endpoint = "<missing configuration>";
        }

        final String username;
        if (config.hasPath("dpl.pth_06.archive.db.username")) {
            username = config.getString("dpl.pth_06.archive.db.username");
        }
        else {
            username = "<missing configuration>";
        }

        final String password;
        if (config.hasPath("dpl.pth_06.archive.db.password")) {
            final String passwordValue = config.getString("dpl.pth_06.archive.db.password");
            password = passwordValue.isEmpty() ? "" : "***";
        }
        else {
            password = "<missing configuration>";
        }

        final String url;
        if (config.hasPath("dpl.pth_06.archive.db.url")) {
            url = config.getString("dpl.pth_06.archive.db.url");
        }
        else {
            url = "<missing configuration>";
        }

        final String streamDbName;
        if (config.hasPath("dpl.pth_06.archive.db.streamdb.name")) {
            streamDbName = config.getString("dpl.pth_06.archive.db.streamdb.name");
        }
        else {
            streamDbName = "<missing configuration>";
        }

        final String journalDbName;
        if (config.hasPath("dpl.pth_06.archive.db.journaldb.name")) {
            journalDbName = config.getString("dpl.pth_06.archive.db.journaldb.name");
        }
        else {
            journalDbName = "<missing configuration>";
        }

        final String hideDatabaseExceptions;
        if (config.hasPath("dpl.pth_06.archive.db.hideDatabaseExceptions")) {
            hideDatabaseExceptions = config.getString("dpl.pth_06.archive.db.hideDatabaseExceptions");
        }
        else {
            hideDatabaseExceptions = "<missing configuration>";
        }

        final String skipNonRfc5424Files;
        if (config.hasPath("dpl.pth_06.archive.s3.skipNonRFC5424Files")) {
            skipNonRfc5424Files = config.getString("dpl.pth_06.archive.s3.skipNonRFC5424Files");
        }
        else {
            skipNonRfc5424Files = "<missing configuration>";
        }

        return Json
                .createObjectBuilder()
                .add("dpl.pth_06.partitions", partitions)
                .add("fs.s3a.endpoint", endpoint)
                .add("dpl.pth_06.archive.db.username", username)
                .add("dpl.pth_06.archive.db.password", password)
                .add("dpl.pth_06.archive.db.url", url)
                .add("dpl.pth_06.archive.db.streamdb.name", streamDbName)
                .add("dpl.pth_06.archive.db.journaldb.name", journalDbName)
                .add("dpl.pth_06.archive.db.hideDatabaseExceptions", hideDatabaseExceptions)
                .add("dpl.pth_06.archive.s3.skipNonRFC5424Files", skipNonRfc5424Files)
                .build();
    }

    @Override
    public boolean equals(final Object o) {
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        final ConstructStreamConfig that = (ConstructStreamConfig) o;
        return Objects.equals(config, that.config);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(config);
    }
}
