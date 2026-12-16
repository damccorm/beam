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
package org.apache.beam.sdk.io.gcp.pubsub;

import static org.apache.beam.sdk.io.gcp.pubsub.PubsubIO.PUBSUB_MESSAGE_MAX_TOTAL_SIZE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import com.google.common.collect.ImmutableMap;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import javax.naming.SizeLimitExceededException;
import org.apache.beam.repackaged.core.org.apache.commons.lang3.RandomStringUtils;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class PreparePubsubWriteDoFnTest implements Serializable {
  @Test
  public void testValidatePubsubMessageOnlyPayload() throws SizeLimitExceededException {
    byte[] data = new byte[1024];
    PubsubMessage message = new PubsubMessage(data, null);

    int messageSize =
        PreparePubsubWriteDoFn.validatePubsubMessage(message, PUBSUB_MESSAGE_MAX_TOTAL_SIZE);

    assertEquals(data.length, messageSize);
  }

  @Test
  public void testValidatePubsubMessagePayloadAndOrderingKey() throws SizeLimitExceededException {
    byte[] data = new byte[1024];
    String orderingKey = "key";
    PubsubMessage message = new PubsubMessage(data, null, null, orderingKey);

    int messageSize =
        PreparePubsubWriteDoFn.validatePubsubMessage(message, PUBSUB_MESSAGE_MAX_TOTAL_SIZE);

    assertEquals(data.length + orderingKey.getBytes(StandardCharsets.UTF_8).length, messageSize);
  }

  @Test
  public void testValidatePubsubMessagePayloadAndAttributes() throws SizeLimitExceededException {
    byte[] data = new byte[1024];
    String attributeKey = "key";
    String attributeValue = "value";
    Map<String, String> attributes = ImmutableMap.of(attributeKey, attributeValue);
    PubsubMessage message = new PubsubMessage(data, attributes);

    int messageSize =
        PreparePubsubWriteDoFn.validatePubsubMessage(message, PUBSUB_MESSAGE_MAX_TOTAL_SIZE);

    assertEquals(
        data.length
            + 6 // PUBSUB_MESSAGE_ATTRIBUTE_ENCODE_ADDITIONAL_BYTES
            + attributeKey.getBytes(StandardCharsets.UTF_8).length
            + attributeValue.getBytes(StandardCharsets.UTF_8).length,
        messageSize);
  }

  @Test
  public void testValidatePubsubMessagePayloadTooLarge() {
    byte[] data = new byte[(10 << 20) + 1];
    PubsubMessage message = new PubsubMessage(data, null);

    assertThrows(
        SizeLimitExceededException.class,
        () -> PreparePubsubWriteDoFn.validatePubsubMessage(message, PUBSUB_MESSAGE_MAX_TOTAL_SIZE));
  }

  @Test
  public void testValidatePubsubMessagePayloadPlusOrderingKeyTooLarge() {
    byte[] data = new byte[(10 << 20)];
    String orderingKey = "key";
    PubsubMessage message = new PubsubMessage(data, null, null, orderingKey);

    assertThrows(
        SizeLimitExceededException.class,
        () -> PreparePubsubWriteDoFn.validatePubsubMessage(message, PUBSUB_MESSAGE_MAX_TOTAL_SIZE));
  }

  @Test
  public void testValidatePubsubMessagePayloadPlusAttributesTooLarge() {
    byte[] data = new byte[(10 << 20)];
    String attributeKey = "key";
    String attributeValue = "value";
    Map<String, String> attributes = ImmutableMap.of(attributeKey, attributeValue);
    PubsubMessage message = new PubsubMessage(data, attributes);

    assertThrows(
        SizeLimitExceededException.class,
        () -> PreparePubsubWriteDoFn.validatePubsubMessage(message, PUBSUB_MESSAGE_MAX_TOTAL_SIZE));
  }

  @Test
  public void testValidatePubsubMessageAttributeKeyTooLarge() {
    byte[] data = new byte[1024];
    String attributeKey = RandomStringUtils.randomAscii(257);
    String attributeValue = "value";
    Map<String, String> attributes = ImmutableMap.of(attributeKey, attributeValue);
    PubsubMessage message = new PubsubMessage(data, attributes);

    assertThrows(
        SizeLimitExceededException.class,
        () -> PreparePubsubWriteDoFn.validatePubsubMessage(message, PUBSUB_MESSAGE_MAX_TOTAL_SIZE));
  }

  @Test
  public void testValidatePubsubMessageAttributeValueTooLarge() {
    byte[] data = new byte[1024];
    String attributeKey = "key";
    String attributeValue = RandomStringUtils.randomAscii(1025);
    Map<String, String> attributes = ImmutableMap.of(attributeKey, attributeValue);
    PubsubMessage message = new PubsubMessage(data, attributes);

    assertThrows(
        SizeLimitExceededException.class,
        () -> PreparePubsubWriteDoFn.validatePubsubMessage(message, PUBSUB_MESSAGE_MAX_TOTAL_SIZE));
  }

  @Test
  public void testValidatePubsubMessageOrderingKeyTooLarge() {
    byte[] data = new byte[1024];
    String orderingKey = RandomStringUtils.randomAscii(1025);
    PubsubMessage message = new PubsubMessage(data, null, null, orderingKey);

    assertThrows(
        SizeLimitExceededException.class,
        () -> PreparePubsubWriteDoFn.validatePubsubMessage(message, PUBSUB_MESSAGE_MAX_TOTAL_SIZE));
  }

  @Test
  public void testValidatePubsubMessageEmptyMessageRejectedNullMap() {
    byte[] data = new byte[0];
    PubsubMessage message = new PubsubMessage(data, null);
    assertThrows(
        "non-empty payload or at least one attribute",
        IllegalArgumentException.class,
        () -> PreparePubsubWriteDoFn.validatePubsubMessage(message, PUBSUB_MESSAGE_MAX_TOTAL_SIZE));
  }

  @Test
  public void testValidatePubsubMessageEmptyMessageRejectedEmptyMap() {
    byte[] data = new byte[0];
    PubsubMessage message = new PubsubMessage(data, ImmutableMap.of());
    assertThrows(
        "non-empty payload or at least one attribute",
        IllegalArgumentException.class,
        () -> PreparePubsubWriteDoFn.validatePubsubMessage(message, PUBSUB_MESSAGE_MAX_TOTAL_SIZE));
  }

  @Test
  public void testValidatePubsubMessageEmptyDataButAttributesAllowed()
      throws SizeLimitExceededException {
    byte[] data = new byte[0];
    PubsubMessage message = new PubsubMessage(data, ImmutableMap.of("key", "value"));
    PreparePubsubWriteDoFn.validatePubsubMessage(message, PUBSUB_MESSAGE_MAX_TOTAL_SIZE);
  }

  @Test
  public void testCheckPubsubMessageSizeFastPathAndFallbacks() throws SizeLimitExceededException {
    // Fast path: 85 3-byte BMP chars = 255 UTF-8 bytes <= 256 limit.
    String key85Bmp = "\u4e2d".repeat(85);
    PreparePubsubWriteDoFn.checkPubsubMessageSize(
        new PubsubMessage(new byte[10], ImmutableMap.of(key85Bmp, "ok")),
        PUBSUB_MESSAGE_MAX_TOTAL_SIZE);

    // Fallback path: 86 3-byte BMP chars = 258 UTF-8 bytes > 256 limit -> throws.
    String key86Bmp = "\u4e2d".repeat(86);
    assertThrows(
        SizeLimitExceededException.class,
        () ->
            PreparePubsubWriteDoFn.checkPubsubMessageSize(
                new PubsubMessage(new byte[10], ImmutableMap.of(key86Bmp, "ok")),
                PUBSUB_MESSAGE_MAX_TOTAL_SIZE));

    // Fallback path: 200 ASCII chars > SAFE_KEY_MAX_CHARS (85), exact size 200 <= 256 -> passes.
    String key200Ascii = "a".repeat(200);
    PreparePubsubWriteDoFn.checkPubsubMessageSize(
        new PubsubMessage(new byte[10], ImmutableMap.of(key200Ascii, "ok")),
        PUBSUB_MESSAGE_MAX_TOTAL_SIZE);

    // Upper-bound exceeds maxPublishBatchSize, exact ASCII size fits -> passes.
    PubsubMessage tight = new PubsubMessage(new byte[10], ImmutableMap.of("abcd", "efgh"));
    // exact = 10 + 6 + 4 + 4 = 24; upperBound = 10 + 6 + 24 = 40.
    PreparePubsubWriteDoFn.checkPubsubMessageSize(tight, 24);
    assertThrows(
        SizeLimitExceededException.class,
        () -> PreparePubsubWriteDoFn.checkPubsubMessageSize(tight, 23));

    // SmallAttrMap direct-indexed path.
    PubsubMessages.SmallAttrMap sm =
        new PubsubMessages.SmallAttrMap(3, "k0", "v0", "k1", "v1", "k2", "v2", null, null);
    PreparePubsubWriteDoFn.checkPubsubMessageSize(
        new PubsubMessage(new byte[10], sm), PUBSUB_MESSAGE_MAX_TOTAL_SIZE);
  }
}
