/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.table.utils;

import org.apache.flink.table.utils.DateTimeUtils.TimeUnitRange;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link DateTimeUtils}. */
class DateTimeUtilsTest {

    @ParameterizedTest(name = "FLOOR({1} TO {2}) in {0}")
    @CsvSource({
        // the start of the unit has another offset than the timestamp
        "America/Los_Angeles, 2021-03-14T10:00-07:00, DAY, 2021-03-14T00:00-08:00",
        "America/Los_Angeles, 2021-11-07T10:00-08:00, DAY, 2021-11-07T00:00-07:00",
        "Europe/Berlin, 2021-03-30T10:00+02:00, WEEK, 2021-03-28T00:00+01:00",
        "Europe/Berlin, 2021-03-31T10:00+02:00, MONTH, 2021-03-01T00:00+01:00",
        "Europe/Berlin, 2021-11-15T10:00+01:00, QUARTER, 2021-10-01T00:00+02:00",
        "Europe/Berlin, 2021-07-15T10:00+02:00, YEAR, 2021-01-01T00:00+01:00",
        "Europe/Berlin, 2021-07-15T10:00+02:00, DECADE, 2020-01-01T00:00+01:00",
        // midnight is skipped, so the day starts at 01:00
        "America/Havana, 2021-03-14T10:00-04:00, DAY, 2021-03-14T01:00-04:00",
        // midnight occurs twice, so the day starts at the first one
        "America/Havana, 2021-11-07T00:30-04:00, DAY, 2021-11-07T00:00-04:00",
        "America/Havana, 2021-11-07T00:30-05:00, DAY, 2021-11-07T00:00-04:00",
        // units below a day keep the offset of the timestamp
        "America/Los_Angeles, 2021-11-07T01:30-07:00, HOUR, 2021-11-07T01:00-07:00",
        "America/Los_Angeles, 2021-11-07T01:30-08:00, HOUR, 2021-11-07T01:00-08:00",
        // no daylight saving time
        "Asia/Shanghai, 2021-07-15T10:00+08:00, YEAR, 2021-01-01T00:00+08:00"
    })
    void testTimestampFloorWithTimeZone(
            String zone, OffsetDateTime timestamp, TimeUnitRange unit, OffsetDateTime expected) {
        final long floor =
                DateTimeUtils.timestampFloor(
                        unit, timestamp.toInstant().toEpochMilli(), TimeZone.getTimeZone(zone));

        assertThat(Instant.ofEpochMilli(floor)).isEqualTo(expected.toInstant());
    }

    @ParameterizedTest(name = "CEIL({1} TO {2}) in {0}")
    @CsvSource({
        // the end of the unit has another offset than the timestamp
        "America/Los_Angeles, 2021-03-14T01:30-08:00, DAY, 2021-03-15T00:00-07:00",
        "America/Los_Angeles, 2021-11-07T00:30-07:00, DAY, 2021-11-08T00:00-08:00",
        "Asia/Jerusalem, 2021-03-25T10:00+02:00, WEEK, 2021-03-28T00:00+03:00",
        "Europe/Berlin, 2021-03-15T10:00+01:00, MONTH, 2021-04-01T00:00+02:00",
        "Europe/Berlin, 2021-02-15T10:00+01:00, QUARTER, 2021-04-01T00:00+02:00",
        "Europe/Berlin, 2021-07-15T10:00+02:00, YEAR, 2022-01-01T00:00+01:00",
        "Europe/Berlin, 2021-07-15T10:00+02:00, DECADE, 2030-01-01T00:00+01:00",
        // midnight occurs twice, and the result is not before the timestamp
        "America/Havana, 2021-11-07T00:00-05:00, DAY, 2021-11-07T00:00-05:00",
        "America/St_Johns, 2010-11-06T23:30-03:30, DAY, 2010-11-07T00:00-03:30",
        // units below a day keep the offset of the timestamp
        "America/Los_Angeles, 2021-11-07T01:30-07:00, HOUR, 2021-11-07T01:00-08:00",
        // no daylight saving time
        "Asia/Shanghai, 2021-07-15T10:00+08:00, YEAR, 2022-01-01T00:00+08:00"
    })
    void testTimestampCeilWithTimeZone(
            String zone, OffsetDateTime timestamp, TimeUnitRange unit, OffsetDateTime expected) {
        final long ceil =
                DateTimeUtils.timestampCeil(
                        unit, timestamp.toInstant().toEpochMilli(), TimeZone.getTimeZone(zone));

        assertThat(Instant.ofEpochMilli(ceil)).isEqualTo(expected.toInstant());
    }
}
