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

import com.google.common.base.Strings;
import java.util.Map;
import javax.naming.SizeLimitExceededException;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.metrics.Lineage;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.errorhandling.BadRecordRouter;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.ValueInSingleWindow;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.joda.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class PreparePubsubWriteDoFn<InputT> extends DoFn<InputT, PubsubMessage> {
  private static final Logger LOG = LoggerFactory.getLogger(PreparePubsubWriteDoFn.class);
  // See https://cloud.google.com/pubsub/quotas#resource_limits.
  private static final int PUBSUB_MESSAGE_DATA_MAX_BYTES = 10 << 20;
  private static final int PUBSUB_MESSAGE_MAX_ATTRIBUTES = 100;
  private static final int PUBSUB_MESSAGE_ATTRIBUTE_MAX_KEY_BYTES = 256;
  private static final int PUBSUB_MESSAGE_ATTRIBUTE_MAX_VALUE_BYTES = 1024;
  private static final int ORDERING_KEY_MAX_BYTE_SIZE = 1024;
  // The amount of bytes that each attribute entry adds up to the request
  private static final int PUBSUB_MESSAGE_ATTRIBUTE_ENCODE_ADDITIONAL_BYTES = 6;
  private final boolean usesOrderingKey;
  private int maxPublishBatchSize;
  private boolean logOrderingKeyUnconfigured = false;
  private SerializableFunction<ValueInSingleWindow<InputT>, PubsubMessage> formatFunction;
  @Nullable SerializableFunction<ValueInSingleWindow<InputT>, PubsubIO.PubsubTopic> topicFunction;

  /** Last TopicPath that reported Lineage. */
  private transient @Nullable String reportedLineage;

  private final BadRecordRouter badRecordRouter;

  private final Coder<InputT> inputCoder;

  private final TupleTag<PubsubMessage> outputTag;

  /**
   * Computes exact UTF-8 byte length matching {@code s.getBytes(UTF_8).length} without allocating.
   */
  private static int utf8EncodedLength(String s) {
    int len = s.length();
    int i = 0;
    while (i < len && s.charAt(i) < 0x80) {
      i++;
    }
    int utf8Len = len;
    for (; i < len; i++) {
      char c = s.charAt(i);
      if (c < 0x80) {
        continue;
      } else if (c < 0x800) {
        utf8Len += 1;
      } else if (Character.isHighSurrogate(c)
          && i + 1 < len
          && Character.isLowSurrogate(s.charAt(i + 1))) {
        utf8Len += 2; // 2 UTF-16 chars -> 4 UTF-8 bytes (+2 net)
        i++;
      } else {
        // BMP >= 0x800 or unpaired surrogate (replaced with U+FFFD = 3 bytes, +2 net)
        utf8Len += 2;
      }
    }
    return utf8Len;
  }

  // Every UTF-16 code unit encodes to at most 3 UTF-8 bytes (surrogate pairs encode 2 code units
  // to 4 bytes, i.e. 2 bytes/char), so strings within these char-length bounds cannot exceed the
  // corresponding UTF-8 byte limits and skip per-character scanning in checkPubsubMessageSize.
  private static final int SAFE_KEY_MAX_CHARS = PUBSUB_MESSAGE_ATTRIBUTE_MAX_KEY_BYTES / 3;
  private static final int SAFE_VALUE_MAX_CHARS = PUBSUB_MESSAGE_ATTRIBUTE_MAX_VALUE_BYTES / 3;
  private static final int SAFE_ORDERING_KEY_MAX_CHARS = ORDERING_KEY_MAX_BYTE_SIZE / 3;

  /**
   * Validates Pub/Sub message size limits using an O(1) per-string worst-case UTF-8 upper bound
   * ({@code 3 * length()}) when the caller does not need the exact encoded size, falling back to
   * {@link #validatePubsubMessage} whenever any individual field or the total upper bound could
   * exceed its limit.
   */
  static void checkPubsubMessageSize(PubsubMessage message, int maxPublishBatchSize)
      throws SizeLimitExceededException {
    int payloadSize = message.getPayload().length;
    if (payloadSize > PUBSUB_MESSAGE_DATA_MAX_BYTES) {
      validatePubsubMessage(message, maxPublishBatchSize);
      return;
    }
    long upperBound = payloadSize;
    @Nullable String orderingKey = message.getOrderingKey();
    if (orderingKey != null) {
      int len = orderingKey.length();
      if (len > SAFE_ORDERING_KEY_MAX_CHARS) {
        validatePubsubMessage(message, maxPublishBatchSize);
        return;
      }
      upperBound += len * 3L;
    }
    final @Nullable Map<String, String> attributes = message.getAttributeMap();
    if (payloadSize == 0 && (attributes == null || attributes.isEmpty())) {
      throw new IllegalArgumentException(
          "Pubsub message must contain a non-empty payload or at least one attribute.");
    }
    if (attributes != null) {
      int attrCount = attributes.size();
      if (attrCount > PUBSUB_MESSAGE_MAX_ATTRIBUTES) {
        validatePubsubMessage(message, maxPublishBatchSize);
        return;
      }
      upperBound += (long) attrCount * PUBSUB_MESSAGE_ATTRIBUTE_ENCODE_ADDITIONAL_BYTES;
      if (attributes instanceof PubsubMessages.SmallAttrMap) {
        PubsubMessages.SmallAttrMap sm = (PubsubMessages.SmallAttrMap) attributes;
        for (int i = 0; i < attrCount; i++) {
          int kLen = sm.keyAt(i).length();
          int vLen = sm.valueAt(i).length();
          if (kLen > SAFE_KEY_MAX_CHARS || vLen > SAFE_VALUE_MAX_CHARS) {
            validatePubsubMessage(message, maxPublishBatchSize);
            return;
          }
          upperBound += (kLen + vLen) * 3L;
        }
      } else {
        for (Map.Entry<String, String> attribute : attributes.entrySet()) {
          int kLen = attribute.getKey().length();
          int vLen = attribute.getValue().length();
          if (kLen > SAFE_KEY_MAX_CHARS || vLen > SAFE_VALUE_MAX_CHARS) {
            validatePubsubMessage(message, maxPublishBatchSize);
            return;
          }
          upperBound += (kLen + vLen) * 3L;
        }
      }
    }
    if (upperBound > maxPublishBatchSize) {
      validatePubsubMessage(message, maxPublishBatchSize);
    }
  }

  static int validatePubsubMessage(PubsubMessage message, int maxPublishBatchSize)
      throws SizeLimitExceededException {
    int payloadSize = message.getPayload().length;
    if (payloadSize > PUBSUB_MESSAGE_DATA_MAX_BYTES) {
      throw new SizeLimitExceededException(
          "Pubsub message data field of length "
              + payloadSize
              + " exceeds maximum of "
              + PUBSUB_MESSAGE_DATA_MAX_BYTES
              + " bytes. See https://cloud.google.com/pubsub/quotas#resource_limits");
    }
    int totalSize = payloadSize;

    @Nullable String orderingKey = message.getOrderingKey();
    if (orderingKey != null) {
      int orderingKeySize = utf8EncodedLength(orderingKey);
      if (orderingKeySize > ORDERING_KEY_MAX_BYTE_SIZE) {
        throw new SizeLimitExceededException(
            "Pubsub message ordering key of length "
                + orderingKeySize
                + " exceeds maximum of "
                + ORDERING_KEY_MAX_BYTE_SIZE
                + " bytes. See https://cloud.google.com/pubsub/quotas#resource_limits");
      }
      totalSize += orderingKeySize;
    }

    final @Nullable Map<String, String> attributes = message.getAttributeMap();
    if (payloadSize == 0 && (attributes == null || attributes.isEmpty())) {
      throw new IllegalArgumentException(
          "Pubsub message must contain a non-empty payload or at least one attribute.");
    }

    if (attributes != null) {
      if (attributes.size() > PUBSUB_MESSAGE_MAX_ATTRIBUTES) {
        throw new SizeLimitExceededException(
            "Pubsub message contains "
                + attributes.size()
                + " attributes which exceeds the maximum of "
                + PUBSUB_MESSAGE_MAX_ATTRIBUTES
                + ". See https://cloud.google.com/pubsub/quotas#resource_limits");
      }

      // Consider attribute encoding overhead, so it doesn't go over the request limits
      totalSize += attributes.size() * PUBSUB_MESSAGE_ATTRIBUTE_ENCODE_ADDITIONAL_BYTES;

      for (Map.Entry<String, String> attribute : attributes.entrySet()) {
        String key = attribute.getKey();
        int keySize = utf8EncodedLength(key);
        if (keySize > PUBSUB_MESSAGE_ATTRIBUTE_MAX_KEY_BYTES) {
          throw new SizeLimitExceededException(
              "Pubsub message attribute key '"
                  + key
                  + "' exceeds the maximum of "
                  + PUBSUB_MESSAGE_ATTRIBUTE_MAX_KEY_BYTES
                  + " bytes. See https://cloud.google.com/pubsub/quotas#resource_limits");
        }
        totalSize += keySize;

        String value = attribute.getValue();
        int valueSize = utf8EncodedLength(value);
        if (valueSize > PUBSUB_MESSAGE_ATTRIBUTE_MAX_VALUE_BYTES) {
          throw new SizeLimitExceededException(
              "Pubsub message attribute value for key '"
                  + key
                  + "' starting with '"
                  + value.substring(0, Math.min(256, value.length()))
                  + "' exceeds the maximum of "
                  + PUBSUB_MESSAGE_ATTRIBUTE_MAX_VALUE_BYTES
                  + " bytes. See https://cloud.google.com/pubsub/quotas#resource_limits");
        }
        totalSize += valueSize;
      }
    }

    if (totalSize > maxPublishBatchSize) {
      throw new SizeLimitExceededException(
          "Pubsub message of length "
              + totalSize
              + " exceeds maximum of "
              + maxPublishBatchSize
              + " bytes, when considering the payload and attributes. "
              + "See https://cloud.google.com/pubsub/quotas#resource_limits");
    }
    return totalSize;
  }

  PreparePubsubWriteDoFn(
      SerializableFunction<ValueInSingleWindow<InputT>, PubsubMessage> formatFunction,
      @Nullable SerializableFunction<ValueInSingleWindow<InputT>, PubsubIO.PubsubTopic>
          topicFunction,
      boolean usesOrderingKey,
      int maxPublishBatchSize,
      BadRecordRouter badRecordRouter,
      Coder<InputT> inputCoder,
      TupleTag<PubsubMessage> outputTag) {
    this.formatFunction = formatFunction;
    this.topicFunction = topicFunction;
    this.usesOrderingKey = usesOrderingKey;
    this.maxPublishBatchSize = maxPublishBatchSize;
    this.badRecordRouter = badRecordRouter;
    this.inputCoder = inputCoder;
    this.outputTag = outputTag;
  }

  @ProcessElement
  public void process(
      @Element InputT element,
      @Timestamp Instant ts,
      BoundedWindow window,
      PaneInfo paneInfo,
      MultiOutputReceiver o)
      throws Exception {
    ValueInSingleWindow<InputT> valueInSingleWindow =
        ValueInSingleWindow.of(element, ts, window, paneInfo);
    PubsubMessage message;
    try {
      message = formatFunction.apply(valueInSingleWindow);
    } catch (Exception e) {
      badRecordRouter.route(
          o,
          element,
          inputCoder,
          e,
          "Failed to serialize PubSub message with provided format function");
      return;
    }
    if (topicFunction != null) {
      try {
        message = message.withTopic(topicFunction.apply(valueInSingleWindow).asPath());
      } catch (Exception e) {
        badRecordRouter.route(
            o, element, inputCoder, e, "Failed to determine PubSub topic using topic function");
        return;
      }
    }
    String topic = message.getTopic();
    // topic shouldn't be null, but lineage report is fail-safe
    if (topic != null && !topic.equals(reportedLineage)) {
      Lineage.getSinks()
          .add(
              "pubsub",
              "topic",
              PubsubClient.topicPathFromPath(topic).getDataCatalogSegments(),
              null);
      reportedLineage = topic;
    }
    if (!usesOrderingKey && !Strings.isNullOrEmpty(message.getOrderingKey())) {
      if (!logOrderingKeyUnconfigured) {
        LOG.warn(
            "Encountered Pubsub message with ordering key but this sink was not configured to "
                + "retain ordering keys, so they will be dropped. Please set #withOrderingKeys().");

        logOrderingKeyUnconfigured = true;
      }
      message = message.withOrderingKey(null);
    }
    try {
      checkPubsubMessageSize(message, maxPublishBatchSize);
    } catch (SizeLimitExceededException e) {
      badRecordRouter.route(
          o,
          element,
          inputCoder,
          new IllegalArgumentException(e),
          "PubSub message limit exceeded, see exception for details");
      return;
    }
    o.get(outputTag).output(message);
  }
}
