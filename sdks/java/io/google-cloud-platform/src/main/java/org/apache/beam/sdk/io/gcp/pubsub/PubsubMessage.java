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

import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.checkerframework.dataflow.qual.Pure;

/**
 * Class representing a Pub/Sub message. Each message contains a single message payload, a map of
 * attached attributes, a message id and an ordering key.
 */
public class PubsubMessage {
  private final @Nullable String topic;
  private final byte[] payload;
  private final @Nullable Map<String, String> attributeMap;
  private final @Nullable String messageId;
  private final @Nullable String orderingKey;

  public PubsubMessage(byte[] payload, @Nullable Map<String, String> attributes) {
    this(null, payload, attributes, null, null);
  }

  public PubsubMessage(
      byte[] payload, @Nullable Map<String, String> attributes, @Nullable String messageId) {
    this(null, payload, attributes, messageId, null);
  }

  public PubsubMessage(
      byte[] payload,
      @Nullable Map<String, String> attributes,
      @Nullable String messageId,
      @Nullable String orderingKey) {
    this(null, payload, attributes, messageId, orderingKey);
  }

  private PubsubMessage(
      @Nullable String topic,
      byte[] payload,
      @Nullable Map<String, String> attributes,
      @Nullable String messageId,
      @Nullable String orderingKey) {
    if (payload == null) {
      throw new NullPointerException("Null payload");
    }
    this.topic = topic;
    this.payload = payload;
    this.attributeMap = attributes;
    this.messageId = messageId;
    this.orderingKey = orderingKey;
  }

  public PubsubMessage withTopic(String topic) {
    return new PubsubMessage(topic, payload, attributeMap, messageId, orderingKey);
  }

  @Pure
  public @Nullable String getTopic() {
    return topic;
  }

  /** Returns the main PubSub message. */
  @Pure
  public byte[] getPayload() {
    return payload;
  }

  /** Returns the given attribute value. If not such attribute exists, returns null. */
  @Pure
  public @Nullable String getAttribute(String attribute) {
    return attributeMap == null ? null : attributeMap.get(attribute);
  }

  /** Returns the full map of attributes. This is an unmodifiable map. */
  @Pure
  public @Nullable Map<String, String> getAttributeMap() {
    return attributeMap;
  }

  /** Returns the messageId of the message populated by Cloud Pub/Sub. */
  @Pure
  public @Nullable String getMessageId() {
    return messageId;
  }

  public PubsubMessage withOrderingKey(@Nullable String orderingKey) {
    return new PubsubMessage(topic, payload, attributeMap, messageId, orderingKey);
  }

  /** Returns the ordering key of the message. */
  @Pure
  public @Nullable String getOrderingKey() {
    return orderingKey;
  }

  @Override
  public String toString() {
    return "Impl{"
        + "topic="
        + topic
        + ", payload="
        + Arrays.toString(payload)
        + ", attributeMap="
        + attributeMap
        + ", messageId="
        + messageId
        + ", orderingKey="
        + orderingKey
        + "}";
  }

  @Override
  public boolean equals(@Nullable Object other) {
    if (other == this) {
      return true;
    }
    if (!(other instanceof PubsubMessage)) {
      return false;
    }
    PubsubMessage that = (PubsubMessage) other;
    return Objects.equals(this.topic, that.topic)
        && Arrays.equals(this.payload, that.payload)
        && Objects.equals(this.attributeMap, that.attributeMap)
        && Objects.equals(this.messageId, that.messageId)
        && Objects.equals(this.orderingKey, that.orderingKey);
  }

  @Override
  public int hashCode() {
    int h = 1;
    h *= 1000003;
    h ^= (topic == null) ? 0 : topic.hashCode();
    h *= 1000003;
    h ^= Arrays.hashCode(payload);
    h *= 1000003;
    h ^= (attributeMap == null) ? 0 : attributeMap.hashCode();
    h *= 1000003;
    h ^= (messageId == null) ? 0 : messageId.hashCode();
    h *= 1000003;
    h ^= (orderingKey == null) ? 0 : orderingKey.hashCode();
    return h;
  }
}
