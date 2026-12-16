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
package org.apache.beam.sdk.io.gcp.bigquery;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.nio.charset.StandardCharsets;
import org.apache.beam.sdk.testing.CoderProperties;
import org.apache.beam.sdk.util.ShardedKey;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link TableDestinationCoderV2}. */
@RunWith(JUnit4.class)
public class TableDestinationCoderV2Test {

  private static final TableDestinationCoderV2 CODER = TableDestinationCoderV2.of();

  @Test
  public void testConsistentWithEquals() throws Exception {
    assertTrue(CODER.consistentWithEquals());
    // V1 omits jsonTimePartitioning (included in TableDestination.equals) and V3 includes
    // jsonClustering (omitted from TableDestination.equals), so neither is consistentWithEquals.
    assertFalse(TableDestinationCoder.of().consistentWithEquals());
    assertFalse(TableDestinationCoderV3.of().consistentWithEquals());

    TableDestination a = new TableDestination("p:d.t", "desc", "{\"type\":\"DAY\"}");
    TableDestination b =
        new TableDestination("p:d.t", "desc", "{\"type\":\"DAY\"}", "{\"fields\":[\"c\"]}");
    TableDestination c = new TableDestination("p:d.t", "desc", "{\"type\":\"HOUR\"}");
    TableDestination d = new TableDestination("p:d.t", null, (String) null);

    CoderProperties.coderConsistentWithEquals(CODER, a, b);
    CoderProperties.coderConsistentWithEquals(CODER, a, c);
    CoderProperties.coderConsistentWithEquals(CODER, a, d);
    CoderProperties.coderDecodeEncodeEqual(CODER, a);
    CoderProperties.coderDecodeEncodeEqual(CODER, d);
  }

  @Test
  public void testShardedKeyCoderInheritsConsistentWithEquals() throws Exception {
    ShardedKey.Coder<TableDestination> shardedCoder = ShardedKey.Coder.of(CODER);
    assertTrue(shardedCoder.consistentWithEquals());

    TableDestination dest = new TableDestination("p:d.t", "desc", "{\"type\":\"DAY\"}");
    ShardedKey<TableDestination> k1 =
        ShardedKey.of(dest, "s1".getBytes(StandardCharsets.UTF_8));
    ShardedKey<TableDestination> k2 =
        ShardedKey.of(
            new TableDestination("p:d.t", "desc", "{\"type\":\"DAY\"}"),
            "s1".getBytes(StandardCharsets.UTF_8));
    ShardedKey<TableDestination> k3 =
        ShardedKey.of(dest, "s2".getBytes(StandardCharsets.UTF_8));

    CoderProperties.coderConsistentWithEquals(shardedCoder, k1, k2);
    CoderProperties.coderConsistentWithEquals(shardedCoder, k1, k3);
  }
}
