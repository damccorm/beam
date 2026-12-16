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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableMap;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Map;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link PubsubMessages}. */
@RunWith(JUnit4.class)
public class PubsubMessagesTest {

  @Test
  public void testRoundTripToProto() {
    byte[] payload = "test-payload".getBytes(StandardCharsets.UTF_8);
    Map<String, String> attributes = ImmutableMap.of("key1", "value1", "key2", "value2");
    String messageId = "test-message-id";
    String orderingKey = "test-ordering-key";

    PubsubMessage originalMessage = new PubsubMessage(payload, attributes, messageId, orderingKey);
    PubsubMessage roundTrippedMessage =
        PubsubMessages.fromProto(PubsubMessages.toProto(originalMessage));

    assertArrayEquals(originalMessage.getPayload(), roundTrippedMessage.getPayload());
    assertEquals(originalMessage.getAttributeMap(), roundTrippedMessage.getAttributeMap());
    assertEquals(originalMessage.getMessageId(), roundTrippedMessage.getMessageId());
    assertEquals(originalMessage.getOrderingKey(), roundTrippedMessage.getOrderingKey());
  }

  @Test
  public void testRoundTripToProto_emptyAttributes() {
    byte[] payload = "test-payload".getBytes(StandardCharsets.UTF_8);
    Map<String, String> attributes = Collections.emptyMap();
    String messageId = "test-message-id";
    String orderingKey = "test-ordering-key";

    PubsubMessage originalMessage = new PubsubMessage(payload, attributes, messageId, orderingKey);
    PubsubMessage roundTrippedMessage =
        PubsubMessages.fromProto(PubsubMessages.toProto(originalMessage));

    assertArrayEquals(originalMessage.getPayload(), roundTrippedMessage.getPayload());
    assertEquals(originalMessage.getAttributeMap(), roundTrippedMessage.getAttributeMap());
    assertEquals(originalMessage.getMessageId(), roundTrippedMessage.getMessageId());
    assertEquals(originalMessage.getOrderingKey(), roundTrippedMessage.getOrderingKey());
  }

  @Test
  public void testRoundTripToProto_nullAttributes() {
    byte[] payload = "test-payload".getBytes(StandardCharsets.UTF_8);
    String messageId = "test-message-id";
    String orderingKey = "test-ordering-key";

    PubsubMessage originalMessage = new PubsubMessage(payload, null, messageId, orderingKey);
    PubsubMessage roundTrippedMessage =
        PubsubMessages.fromProto(PubsubMessages.toProto(originalMessage));

    assertArrayEquals(originalMessage.getPayload(), roundTrippedMessage.getPayload());
    // PubsubMessage.fromProto returns an empty map when proto attributes map is empty
    assertEquals(Collections.emptyMap(), roundTrippedMessage.getAttributeMap());
    assertEquals(originalMessage.getMessageId(), roundTrippedMessage.getMessageId());
    assertEquals(originalMessage.getOrderingKey(), roundTrippedMessage.getOrderingKey());
  }

  @Test
  public void testRoundTripToProto_nullMessageIdAndOrderingKey() {
    byte[] payload = "test-payload".getBytes(StandardCharsets.UTF_8);
    Map<String, String> attributes = ImmutableMap.of("key", "value");

    PubsubMessage originalMessage = new PubsubMessage(payload, attributes, null, null);
    PubsubMessage roundTrippedMessage =
        PubsubMessages.fromProto(PubsubMessages.toProto(originalMessage));

    assertArrayEquals(originalMessage.getPayload(), roundTrippedMessage.getPayload());
    assertEquals(originalMessage.getAttributeMap(), roundTrippedMessage.getAttributeMap());
    // protobuf translates null string into empty string.
    assertTrue(roundTrippedMessage.getMessageId().isEmpty());
    assertTrue(roundTrippedMessage.getOrderingKey().isEmpty());
  }

  @Test
  public void testRoundTripToProto_messageIdAndOrderingKey() {
    byte[] payload = "test-payload".getBytes(StandardCharsets.UTF_8);
    Map<String, String> attributes = ImmutableMap.of("key", "value");

    PubsubMessage originalMessage =
        new PubsubMessage(payload, attributes, "messageId", "orderingKey");
    PubsubMessage roundTrippedMessage =
        PubsubMessages.fromProto(PubsubMessages.toProto(originalMessage));

    assertArrayEquals(originalMessage.getPayload(), roundTrippedMessage.getPayload());
    assertEquals(originalMessage.getAttributeMap(), roundTrippedMessage.getAttributeMap());
    assertEquals(originalMessage.getOrderingKey(), roundTrippedMessage.getOrderingKey());
    assertEquals(originalMessage.getMessageId(), roundTrippedMessage.getMessageId());
  }

  @Test
  public void testParsePayloadAsPubsubMessageProto() {
    byte[] payload = "test-payload".getBytes(StandardCharsets.UTF_8);
    PubsubMessage originalMessage = new PubsubMessage(payload, null, null, null);

    byte[] serialized =
        new PubsubMessages.ParsePayloadAsPubsubMessageProto().apply(originalMessage);
    PubsubMessage roundTrippedMessage =
        new PubsubMessages.ParsePubsubMessageProtoAsPayload().apply(serialized);

    assertArrayEquals(originalMessage.getPayload(), roundTrippedMessage.getPayload());
    assertEquals(Collections.emptyMap(), roundTrippedMessage.getAttributeMap());
    assertTrue(
        roundTrippedMessage.getMessageId() == null || roundTrippedMessage.getMessageId().isEmpty());
    assertTrue(
        roundTrippedMessage.getOrderingKey() == null
            || roundTrippedMessage.getOrderingKey().isEmpty());
  }

  @Test
  public void testParsePayloadAsPubsubMessageProto_emptyPayload() {
    byte[] payload = new byte[0];
    PubsubMessage originalMessage = new PubsubMessage(payload, null, null, null);

    byte[] serialized =
        new PubsubMessages.ParsePayloadAsPubsubMessageProto().apply(originalMessage);
    PubsubMessage roundTrippedMessage =
        new PubsubMessages.ParsePubsubMessageProtoAsPayload().apply(serialized);

    assertArrayEquals(originalMessage.getPayload(), roundTrippedMessage.getPayload());
    assertEquals(Collections.emptyMap(), roundTrippedMessage.getAttributeMap());
    assertTrue(
        roundTrippedMessage.getMessageId() == null || roundTrippedMessage.getMessageId().isEmpty());
    assertTrue(
        roundTrippedMessage.getOrderingKey() == null
            || roundTrippedMessage.getOrderingKey().isEmpty());
  }

  @Test
  public void testParsePayloadAsPubsubMessageProto_withAttributes() {
    byte[] payload = "test-payload".getBytes(StandardCharsets.UTF_8);
    Map<String, String> attributes = ImmutableMap.of("key1", "value1", "key2", "value2");
    PubsubMessage originalMessage = new PubsubMessage(payload, attributes, null, null);

    byte[] serialized =
        new PubsubMessages.ParsePayloadAsPubsubMessageProto().apply(originalMessage);
    PubsubMessage roundTrippedMessage =
        new PubsubMessages.ParsePubsubMessageProtoAsPayload().apply(serialized);

    assertArrayEquals(originalMessage.getPayload(), roundTrippedMessage.getPayload());
    assertEquals(originalMessage.getAttributeMap(), roundTrippedMessage.getAttributeMap());
    assertTrue(
        roundTrippedMessage.getMessageId() == null || roundTrippedMessage.getMessageId().isEmpty());
    assertTrue(
        roundTrippedMessage.getOrderingKey() == null
            || roundTrippedMessage.getOrderingKey().isEmpty());
  }

  @Test
  public void testParsePayloadAsPubsubMessageProto_fastPathAndFallbacks() {
    PubsubMessages.ParsePayloadAsPubsubMessageProto encoder =
        new PubsubMessages.ParsePayloadAsPubsubMessageProto();
    PubsubMessages.ParsePubsubMessageProtoAsPayload decoder =
        new PubsubMessages.ParsePubsubMessageProtoAsPayload();

    // Multi-byte varint payload (300 bytes) + single attribute + empty value + ordering key.
    byte[] bigPayload = new byte[300];
    for (int i = 0; i < bigPayload.length; i++) {
      bigPayload[i] = (byte) (i & 0xFF);
    }
    PubsubMessage singleAttr =
        new PubsubMessage(bigPayload, ImmutableMap.of("only", ""), "msg-123", "ord-1");
    byte[] singleBytes = encoder.apply(singleAttr);
    try {
      assertEquals(
          PubsubMessages.toProto(singleAttr),
          com.google.pubsub.v1.PubsubMessage.parseFrom(singleBytes));
    } catch (com.google.protobuf.InvalidProtocolBufferException e) {
      throw new AssertionError(e);
    }
    PubsubMessage singleRt = decoder.apply(singleBytes);
    assertArrayEquals(bigPayload, singleRt.getPayload());
    assertEquals(ImmutableMap.of("only", ""), singleRt.getAttributeMap());
    assertEquals("msg-123", singleRt.getMessageId());
    assertEquals("ord-1", singleRt.getOrderingKey());

    // Non-ASCII UTF-8 attributes fall back cleanly to CodedOutputStream / CodedInputStream.
    PubsubMessage utf8Msg =
        new PubsubMessage(
            "hi".getBytes(StandardCharsets.UTF_8),
            ImmutableMap.of("city", "caf\u00e9", "k2", "v2"),
            "id-\u00e9",
            "ok");
    byte[] utf8Bytes = encoder.apply(utf8Msg);
    PubsubMessage utf8Rt = decoder.apply(utf8Bytes);
    assertEquals(utf8Msg.getAttributeMap(), utf8Rt.getAttributeMap());
    assertEquals("id-\u00e9", utf8Rt.getMessageId());

    // Proto with publish_time (field 4, length-delimited) is skipped cleanly.
    com.google.pubsub.v1.PubsubMessage protoWithTs =
        com.google.pubsub.v1.PubsubMessage.newBuilder()
            .setData(com.google.protobuf.ByteString.copyFromUtf8("payload"))
            .putAttributes("source", "us-central1")
            .putAttributes("region", "us")
            .setMessageId("m-9")
            .setPublishTime(com.google.protobuf.Timestamp.newBuilder().setSeconds(123456L).build())
            .setOrderingKey("ord-1")
            .build();
    PubsubMessage tsRt = decoder.apply(protoWithTs.toByteArray());
    assertArrayEquals("payload".getBytes(StandardCharsets.UTF_8), tsRt.getPayload());
    assertEquals(
        ImmutableMap.of("source", "us-central1", "region", "us"), tsRt.getAttributeMap());
    assertEquals("m-9", tsRt.getMessageId());
    assertEquals("ord-1", tsRt.getOrderingKey());

    // Malformed wire bytes still throw RuntimeException.
    try {
      decoder.apply(new byte[] {0x0A, 0x7F, 0x01});
      throw new AssertionError("Expected RuntimeException for truncated proto");
    } catch (RuntimeException expected) {
      // expected
    }
  }

  @Test
  public void testParsePayloadAsPubsubMessageProto_smallAttrMapAndDuplicates() throws Exception {
    PubsubMessages.ParsePayloadAsPubsubMessageProto encoder =
        new PubsubMessages.ParsePayloadAsPubsubMessageProto();
    PubsubMessages.ParsePubsubMessageProtoAsPayload decoder =
        new PubsubMessages.ParsePubsubMessageProtoAsPayload();

    for (int n = 2; n <= 5; n++) {
      java.util.LinkedHashMap<String, String> expected = new java.util.LinkedHashMap<>();
      for (int i = 0; i < n; i++) {
        expected.put("k" + i, "v" + i);
      }
      PubsubMessage rt =
          decoder.apply(
              encoder.apply(
                  new PubsubMessage("p".getBytes(StandardCharsets.UTF_8), expected, "id", "")));
      Map<String, String> got = rt.getAttributeMap();
      assertEquals(expected, got);
      assertEquals(expected.hashCode(), got.hashCode());
      assertEquals(n, got.size());
      assertEquals("v0", got.get("k0"));
      assertEquals("v" + (n - 1), got.get("k" + (n - 1)));
      assertTrue(got.containsKey("k0"));
      assertTrue(!got.containsKey("missing"));
      assertEquals(null, got.get(null));
      assertEquals(null, got.get("missing"));
      assertEquals(expected, new java.util.HashMap<>(got));
      java.util.HashMap<String, String> viaForEach = new java.util.HashMap<>();
      got.forEach(viaForEach::put);
      assertEquals(expected, viaForEach);
      // Verify unmodifiable and Java-serializable.
      try {
        got.put("x", "y");
        throw new AssertionError("Expected UnsupportedOperationException");
      } catch (UnsupportedOperationException ok) {
        // expected
      }
      java.io.ByteArrayOutputStream baos = new java.io.ByteArrayOutputStream();
      try (java.io.ObjectOutputStream oos = new java.io.ObjectOutputStream(baos)) {
        oos.writeObject(got);
      }
      try (java.io.ObjectInputStream ois =
          new java.io.ObjectInputStream(new java.io.ByteArrayInputStream(baos.toByteArray()))) {
        assertEquals(expected, ois.readObject());
      }
    }

    // Duplicate attribute keys on the wire: protobuf map semantics keep the last value.
    java.io.ByteArrayOutputStream raw = new java.io.ByteArrayOutputStream();
    com.google.protobuf.CodedOutputStream cos = com.google.protobuf.CodedOutputStream.newInstance(raw);
    String[][] pairs = {{"a", "1"}, {"b", "2"}, {"a", "3"}, {"b", "4"}, {"c", "5"}};
    for (String[] kv : pairs) {
      int entryLen =
          com.google.protobuf.CodedOutputStream.computeStringSize(1, kv[0])
              + com.google.protobuf.CodedOutputStream.computeStringSize(2, kv[1]);
      cos.writeTag(2, com.google.protobuf.WireFormat.WIRETYPE_LENGTH_DELIMITED);
      cos.writeUInt32NoTag(entryLen);
      cos.writeString(1, kv[0]);
      cos.writeString(2, kv[1]);
    }
    cos.flush();
    PubsubMessage dupRt = decoder.apply(raw.toByteArray());
    assertEquals(ImmutableMap.of("a", "3", "b", "4", "c", "5"), dupRt.getAttributeMap());
  }
}
