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

import com.google.common.collect.ImmutableMap;
import com.google.protobuf.ByteString;
import com.google.protobuf.CodedInputStream;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.WireFormat;
import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiConsumer;
import javax.annotation.Nullable;
import org.apache.beam.sdk.transforms.SerializableFunction;

/** Common util functions for converting between PubsubMessage proto and {@link PubsubMessage}. */
public final class PubsubMessages {
  private static final byte[] EMPTY_BYTES = new byte[0];
  private static final int DATA_TAG =
      (com.google.pubsub.v1.PubsubMessage.DATA_FIELD_NUMBER << 3)
          | WireFormat.WIRETYPE_LENGTH_DELIMITED;
  private static final int ATTRIBUTES_TAG =
      (com.google.pubsub.v1.PubsubMessage.ATTRIBUTES_FIELD_NUMBER << 3)
          | WireFormat.WIRETYPE_LENGTH_DELIMITED;
  private static final int MESSAGE_ID_TAG =
      (com.google.pubsub.v1.PubsubMessage.MESSAGE_ID_FIELD_NUMBER << 3)
          | WireFormat.WIRETYPE_LENGTH_DELIMITED;
  private static final int ORDERING_KEY_TAG =
      (com.google.pubsub.v1.PubsubMessage.ORDERING_KEY_FIELD_NUMBER << 3)
          | WireFormat.WIRETYPE_LENGTH_DELIMITED;
  private static final int MAP_KEY_TAG = (1 << 3) | WireFormat.WIRETYPE_LENGTH_DELIMITED;
  private static final int MAP_VALUE_TAG = (2 << 3) | WireFormat.WIRETYPE_LENGTH_DELIMITED;
  private static final int ATTRIBUTES_TAG_SIZE =
      CodedOutputStream.computeTagSize(com.google.pubsub.v1.PubsubMessage.ATTRIBUTES_FIELD_NUMBER);
  private static final int MAX_CACHED_ASCII_LEN = 32;
  private static final int KEY_CACHE_MASK = 63;
  private static final int VAL_CACHE_MASK = 127;
  private static final int MAX_SCRATCH_ATTRS = 64;

  private static final class DecodeCache {
    final byte[][] keyBytes = new byte[KEY_CACHE_MASK + 1][];
    final String[] keys = new String[KEY_CACHE_MASK + 1];
    final String[] vals = new String[VAL_CACHE_MASK + 1];
    int valHits;
    int valMisses;
    boolean valEnabled = true;

    @Nullable
    String decodeKey(byte[] buf, int off, int len) {
      if (len == 0) {
        return "";
      }
      if (len > MAX_CACHED_ASCII_LEN) {
        return decodeAscii(buf, off, len);
      }
      int h =
          (len * 31)
              ^ (buf[off] & 0x7F)
              ^ ((buf[off + len - 1] & 0x7F) << 8)
              ^ (len >= 2 ? ((buf[off + len - 2] & 0x7F) << 16) : 0);
      int slot = (h * 0x9E3779B9) >>> 26;
      byte[] kb = keyBytes[slot];
      if (kb != null && kb.length == len && Arrays.equals(buf, off, off + len, kb, 0, len)) {
        // kb was verified ASCII on insertion, so matching bytes prove ASCII as well.
        return keys[slot];
      }
      for (int i = 0; i < len; i++) {
        if (buf[off + i] < 0) {
          return null;
        }
      }
      byte[] copy = Arrays.copyOfRange(buf, off, off + len);
      String s = new String(copy, StandardCharsets.ISO_8859_1);
      keyBytes[slot] = copy;
      keys[slot] = s;
      return s;
    }

    @Nullable
    String decodeValue(byte[] buf, int off, int len) {
      if (len == 0) {
        return "";
      }
      if (!valEnabled || len > MAX_CACHED_ASCII_LEN) {
        return decodeAscii(buf, off, len);
      }
      int h =
          (len * 31)
              ^ (buf[off] & 0x7F)
              ^ ((buf[off + len - 1] & 0x7F) << 8)
              ^ (len >= 2 ? ((buf[off + len - 2] & 0x7F) << 16) : 0);
      int slot = (h * 0x9E3779B9) >>> 25;
      String cached = vals[slot];
      int i = 0;
      if (cached != null && cached.length() == len) {
        for (; i < len; i++) {
          byte b = buf[off + i];
          if (b < 0) {
            return null;
          }
          if ((byte) cached.charAt(i) != b) {
            break;
          }
        }
        if (i == len) {
          valHits++;
          return cached;
        }
      }
      for (; i < len; i++) {
        if (buf[off + i] < 0) {
          return null;
        }
      }
      String s = new String(buf, off, len, StandardCharsets.ISO_8859_1);
      vals[slot] = s;
      int misses = ++valMisses;
      if ((misses & 0xFF) == 0 && valHits < (misses >>> 1)) {
        valEnabled = false;
      }
      return s;
    }
  }

  private static final class EncodeScratch {
    final String[] keys = new String[MAX_SCRATCH_ATTRS];
    final String[] vals = new String[MAX_SCRATCH_ATTRS];
    final int[] entrySizes = new int[MAX_SCRATCH_ATTRS];
  }

  private static final ThreadLocal<DecodeCache> DECODE_CACHE =
      ThreadLocal.withInitial(DecodeCache::new);
  private static final ThreadLocal<EncodeScratch> ENCODE_SCRATCH =
      ThreadLocal.withInitial(EncodeScratch::new);

  private static @Nullable String decodeAscii(byte[] buf, int off, int len) {
    if (len == 0) {
      return "";
    }
    int end = off + len;
    for (int i = off; i < end; i++) {
      if (buf[i] < 0) {
        return null;
      }
    }
    return new String(buf, off, len, StandardCharsets.ISO_8859_1);
  }

  private static boolean isAscii(String s) {
    int n = s.length();
    for (int i = 0; i < n; i++) {
      if (s.charAt(i) >= 0x80) {
        return false;
      }
    }
    return true;
  }

  private static int varint32Size(int v) {
    if ((v & (~0 << 7)) == 0) {
      return 1;
    }
    if ((v & (~0 << 14)) == 0) {
      return 2;
    }
    if ((v & (~0 << 21)) == 0) {
      return 3;
    }
    if ((v & (~0 << 28)) == 0) {
      return 4;
    }
    return 5;
  }

  private static int writeVarint32(byte[] out, int pos, int v) {
    while ((v & ~0x7F) != 0) {
      out[pos++] = (byte) ((v & 0x7F) | 0x80);
      v >>>= 7;
    }
    out[pos++] = (byte) v;
    return pos;
  }

  private static int writeAsciiString(byte[] out, int pos, byte tag, String s) {
    int len = s.length();
    out[pos++] = tag;
    pos = writeVarint32(out, pos, len);
    for (int i = 0; i < len; i++) {
      out[pos++] = (byte) s.charAt(i);
    }
    return pos;
  }

  private PubsubMessages() {}

  public static com.google.pubsub.v1.PubsubMessage toProto(PubsubMessage input) {
    @Nullable Map<String, String> attributes = input.getAttributeMap();
    com.google.pubsub.v1.PubsubMessage.Builder message =
        com.google.pubsub.v1.PubsubMessage.newBuilder()
            .setData(ByteString.copyFrom(input.getPayload()));
    // TODO(https://github.com/apache/beam/issues/19787) this should not be null
    if (attributes != null && !attributes.isEmpty()) {
      message.putAllAttributes(attributes);
    }
    @Nullable String messageId = input.getMessageId();
    if (messageId != null && !messageId.isEmpty()) {
      message.setMessageId(messageId);
    }

    @Nullable String orderingKey = input.getOrderingKey();
    if (orderingKey != null && !orderingKey.isEmpty()) {
      message.setOrderingKey(orderingKey);
    }
    return message.build();
  }

  // Direct wire serialization matching toProto(input).toByteArray() without intermediate
  // com.google.pubsub.v1.PubsubMessage / ByteString / MapField allocations.
  private static byte[] toSerializedPubsubMessageProto(PubsubMessage input) {
    byte[] payload = input.getPayload();
    @Nullable Map<String, String> attributes = input.getAttributeMap();
    @Nullable String messageId = input.getMessageId();
    @Nullable String orderingKey = input.getOrderingKey();

    boolean hasPayload = payload != null && payload.length > 0;
    boolean hasAttributes = attributes != null && !attributes.isEmpty();
    boolean hasMessageId = messageId != null && !messageId.isEmpty();
    boolean hasOrderingKey = orderingKey != null && !orderingKey.isEmpty();

    if (!hasPayload && !hasAttributes && !hasMessageId && !hasOrderingKey) {
      return EMPTY_BYTES;
    }

    byte[] fast =
        trySerializeAsciiFast(
            payload,
            hasPayload,
            attributes,
            hasAttributes,
            messageId,
            hasMessageId,
            orderingKey,
            hasOrderingKey);
    if (fast != null) {
      return fast;
    }

    int size = 0;
    if (hasPayload) {
      size +=
          CodedOutputStream.computeByteArraySize(
              com.google.pubsub.v1.PubsubMessage.DATA_FIELD_NUMBER, payload);
    }
    int[] attrEntrySizes = null;
    if (hasAttributes) {
      attrEntrySizes = new int[attributes.size()];
      int idx = 0;
      for (Map.Entry<String, String> entry : attributes.entrySet()) {
        String key = Objects.requireNonNull(entry.getKey());
        String val = Objects.requireNonNull(entry.getValue());
        int entrySize =
            (key.isEmpty() ? 0 : CodedOutputStream.computeStringSize(1, key))
                + (val.isEmpty() ? 0 : CodedOutputStream.computeStringSize(2, val));
        attrEntrySizes[idx++] = entrySize;
        size +=
            ATTRIBUTES_TAG_SIZE
                + CodedOutputStream.computeUInt32SizeNoTag(entrySize)
                + entrySize;
      }
    }
    if (hasMessageId) {
      size +=
          CodedOutputStream.computeStringSize(
              com.google.pubsub.v1.PubsubMessage.MESSAGE_ID_FIELD_NUMBER, messageId);
    }
    if (hasOrderingKey) {
      size +=
          CodedOutputStream.computeStringSize(
              com.google.pubsub.v1.PubsubMessage.ORDERING_KEY_FIELD_NUMBER, orderingKey);
    }

    byte[] serialized = new byte[size];
    try {
      CodedOutputStream output = CodedOutputStream.newInstance(serialized);
      if (hasPayload) {
        output.writeByteArray(com.google.pubsub.v1.PubsubMessage.DATA_FIELD_NUMBER, payload);
      }
      if (hasAttributes && attrEntrySizes != null) {
        int idx = 0;
        for (Map.Entry<String, String> entry : attributes.entrySet()) {
          String key = entry.getKey();
          String val = entry.getValue();
          int entrySize = attrEntrySizes[idx++];
          output.writeUInt32NoTag(ATTRIBUTES_TAG);
          output.writeUInt32NoTag(entrySize);
          if (!key.isEmpty()) {
            output.writeString(1, key);
          }
          if (!val.isEmpty()) {
            output.writeString(2, val);
          }
        }
      }
      if (hasMessageId) {
        output.writeString(com.google.pubsub.v1.PubsubMessage.MESSAGE_ID_FIELD_NUMBER, messageId);
      }
      if (hasOrderingKey) {
        output.writeString(
            com.google.pubsub.v1.PubsubMessage.ORDERING_KEY_FIELD_NUMBER, orderingKey);
      }
      output.checkNoSpaceLeft();
    } catch (IOException e) {
      // Should not happen since we are writing to a byte array of the exact size.
      throw new RuntimeException(
          "Unexpected error while serializing PubsubMessage to a byte array.", e);
    }
    return serialized;
  }

  private static @Nullable byte[] trySerializeAsciiFast(
      byte[] payload,
      boolean hasPayload,
      @Nullable Map<String, String> attributes,
      boolean hasAttributes,
      @Nullable String messageId,
      boolean hasMessageId,
      @Nullable String orderingKey,
      boolean hasOrderingKey) {
    int attrCount = hasAttributes && attributes != null ? attributes.size() : 0;
    if (attrCount > MAX_SCRATCH_ATTRS) {
      return null;
    }
    if (hasMessageId && messageId != null && !isAscii(messageId)) {
      return null;
    }
    if (hasOrderingKey && orderingKey != null && !isAscii(orderingKey)) {
      return null;
    }
    int size = 0;
    if (hasPayload) {
      int plen = payload.length;
      size += 1 + varint32Size(plen) + plen;
    }
    EncodeScratch scratch = null;
    int captured = 0;
    try {
      if (attrCount > 0 && attributes != null) {
        scratch = ENCODE_SCRATCH.get();
        String[] keys = scratch.keys;
        String[] vals = scratch.vals;
        int[] entrySizes = scratch.entrySizes;
        if (attributes instanceof SmallAttrMap) {
          SmallAttrMap sm = (SmallAttrMap) attributes;
          for (int i = 0; i < sm.size; i++) {
            String key = sm.keyAt(i);
            String val = sm.valueAt(i);
            if (!isAscii(key) || !isAscii(val)) {
              return null;
            }
            int kLen = key.length();
            int vLen = val.length();
            int entrySize =
                (kLen == 0 ? 0 : 1 + varint32Size(kLen) + kLen)
                    + (vLen == 0 ? 0 : 1 + varint32Size(vLen) + vLen);
            keys[captured] = key;
            vals[captured] = val;
            entrySizes[captured] = entrySize;
            captured++;
            size += 1 + varint32Size(entrySize) + entrySize;
          }
        } else {
          for (Map.Entry<String, String> entry : attributes.entrySet()) {
            String key = Objects.requireNonNull(entry.getKey());
            String val = Objects.requireNonNull(entry.getValue());
            if (!isAscii(key) || !isAscii(val)) {
              return null;
            }
            int kLen = key.length();
            int vLen = val.length();
            int entrySize =
                (kLen == 0 ? 0 : 1 + varint32Size(kLen) + kLen)
                    + (vLen == 0 ? 0 : 1 + varint32Size(vLen) + vLen);
            keys[captured] = key;
            vals[captured] = val;
            entrySizes[captured] = entrySize;
            captured++;
            size += 1 + varint32Size(entrySize) + entrySize;
          }
        }
      }
      if (hasMessageId && messageId != null) {
        int mLen = messageId.length();
        size += 1 + varint32Size(mLen) + mLen;
      }
      if (hasOrderingKey && orderingKey != null) {
        int oLen = orderingKey.length();
        size += 1 + varint32Size(oLen) + oLen;
      }
      byte[] out = new byte[size];
      int pos = 0;
      if (hasPayload) {
        int plen = payload.length;
        out[pos++] = (byte) DATA_TAG;
        pos = writeVarint32(out, pos, plen);
        System.arraycopy(payload, 0, out, pos, plen);
        pos += plen;
      }
      if (captured > 0 && scratch != null) {
        String[] keys = scratch.keys;
        String[] vals = scratch.vals;
        int[] entrySizes = scratch.entrySizes;
        for (int i = 0; i < captured; i++) {
          out[pos++] = (byte) ATTRIBUTES_TAG;
          pos = writeVarint32(out, pos, entrySizes[i]);
          String key = keys[i];
          if (!key.isEmpty()) {
            pos = writeAsciiString(out, pos, (byte) MAP_KEY_TAG, key);
          }
          String val = vals[i];
          if (!val.isEmpty()) {
            pos = writeAsciiString(out, pos, (byte) MAP_VALUE_TAG, val);
          }
        }
      }
      if (hasMessageId && messageId != null) {
        pos = writeAsciiString(out, pos, (byte) MESSAGE_ID_TAG, messageId);
      }
      if (hasOrderingKey && orderingKey != null) {
        pos = writeAsciiString(out, pos, (byte) ORDERING_KEY_TAG, orderingKey);
      }
      if (pos != size) {
        return null;
      }
      return out;
    } finally {
      if (scratch != null && captured > 0) {
        Arrays.fill(scratch.keys, 0, captured, null);
        Arrays.fill(scratch.vals, 0, captured, null);
      }
    }
  }

  /**
   * Compact single-object immutable map for 2–4 non-null Pub/Sub string attributes, avoiding {@code
   * HashMap} + {@code Node[8]} + per-entry {@code Node} + {@code UnmodifiableMap} allocations on
   * every decoded message while matching {@code Collections.unmodifiableMap(HashMap)} semantics
   * (including returning {@code null} on {@code get(null)} and being {@link Serializable}).
   */
  static final class SmallAttrMap extends AbstractMap<String, String>
      implements Serializable {
    private static final long serialVersionUID = 1L;
    final int size;
    final String k0;
    final String v0;
    final String k1;
    final String v1;
    @Nullable final String k2;
    @Nullable final String v2;
    @Nullable final String k3;
    @Nullable final String v3;

    SmallAttrMap(
        int size,
        String k0,
        String v0,
        String k1,
        String v1,
        @Nullable String k2,
        @Nullable String v2,
        @Nullable String k3,
        @Nullable String v3) {
      this.size = size;
      this.k0 = k0;
      this.v0 = v0;
      this.k1 = k1;
      this.v1 = v1;
      this.k2 = k2;
      this.v2 = v2;
      this.k3 = k3;
      this.v3 = v3;
    }

    @Override
    public int size() {
      return size;
    }

    @Override
    public boolean isEmpty() {
      return false;
    }

    String keyAt(int idx) {
      switch (idx) {
        case 0:
          return k0;
        case 1:
          return k1;
        case 2:
          return Objects.requireNonNull(k2);
        default:
          return Objects.requireNonNull(k3);
      }
    }

    String valueAt(int idx) {
      switch (idx) {
        case 0:
          return v0;
        case 1:
          return v1;
        case 2:
          return Objects.requireNonNull(v2);
        default:
          return Objects.requireNonNull(v3);
      }
    }

    @Override
    @Nullable
    public String get(@Nullable Object key) {
      if (!(key instanceof String)) {
        return null;
      }
      if (k0.equals(key)) {
        return v0;
      }
      if (k1.equals(key)) {
        return v1;
      }
      if (size > 2 && k2 != null && k2.equals(key)) {
        return v2;
      }
      if (size > 3 && k3 != null && k3.equals(key)) {
        return v3;
      }
      return null;
    }

    @Override
    public boolean containsKey(@Nullable Object key) {
      return get(key) != null;
    }

    @Override
    public void forEach(BiConsumer<? super String, ? super String> action) {
      Objects.requireNonNull(action);
      action.accept(k0, v0);
      action.accept(k1, v1);
      if (size > 2) {
        action.accept(k2, v2);
      }
      if (size > 3) {
        action.accept(k3, v3);
      }
    }

    @Override
    public Set<Entry<String, String>> entrySet() {
      return new AbstractSet<Entry<String, String>>() {
        @Override
        public int size() {
          return size;
        }

        @Override
        public Iterator<Entry<String, String>> iterator() {
          return new Iterator<Entry<String, String>>() {
            private int idx;

            @Override
            public boolean hasNext() {
              return idx < size;
            }

            @Override
            public Entry<String, String> next() {
              if (idx >= size) {
                throw new NoSuchElementException();
              }
              switch (idx++) {
                case 0:
                  return new SimpleImmutableEntry<>(k0, v0);
                case 1:
                  return new SimpleImmutableEntry<>(k1, v1);
                case 2:
                  return new SimpleImmutableEntry<>(k2, v2);
                default:
                  return new SimpleImmutableEntry<>(k3, v3);
              }
            }
          };
        }
      };
    }
  }

  private static @Nullable PubsubMessage tryParseAsciiFast(byte[] input) {
    final int limit = input.length;
    int pos = 0;
    byte[] data = EMPTY_BYTES;
    int attrCount = 0;
    @Nullable String k0 = null;
    @Nullable String v0 = null;
    @Nullable String k1 = null;
    @Nullable String v1 = null;
    @Nullable String k2 = null;
    @Nullable String v2 = null;
    @Nullable String k3 = null;
    @Nullable String v3 = null;
    @Nullable Map<String, String> attributes = null;
    String messageId = "";
    String orderingKey = "";
    DecodeCache cache = null;
    while (pos < limit) {
      int tag = input[pos++] & 0xFF;
      if (tag == 0 || (tag & 0x80) != 0 || (tag & 0x07) != WireFormat.WIRETYPE_LENGTH_DELIMITED) {
        return null;
      }
      if (pos >= limit) {
        return null;
      }
      int len = input[pos++];
      if (len < 0) {
        len &= 0x7F;
        int shift = 7;
        while (true) {
          if (pos >= limit || shift > 28) {
            return null;
          }
          int b = input[pos++];
          if (shift == 28 && (b & ~0x0F) != 0) {
            return null;
          }
          len |= (b & 0x7F) << shift;
          if (b >= 0) {
            break;
          }
          shift += 7;
        }
      }
      if (len < 0 || len > limit - pos) {
        return null;
      }
      int fieldEnd = pos + len;
      if (tag == DATA_TAG) {
        data = len == 0 ? EMPTY_BYTES : Arrays.copyOfRange(input, pos, fieldEnd);
      } else if (tag == ATTRIBUTES_TAG) {
        if (cache == null) {
          cache = DECODE_CACHE.get();
        }
        String attrKey = "";
        String attrVal = "";
        int p = pos;
        while (p < fieldEnd) {
          int entryTag = input[p++] & 0xFF;
          if (entryTag != MAP_KEY_TAG && entryTag != MAP_VALUE_TAG) {
            return null;
          }
          if (p >= fieldEnd) {
            return null;
          }
          int sLen = input[p++];
          if (sLen < 0) {
            sLen &= 0x7F;
            int shift = 7;
            while (true) {
              if (p >= fieldEnd || shift > 28) {
                return null;
              }
              int b = input[p++];
              if (shift == 28 && (b & ~0x0F) != 0) {
                return null;
              }
              sLen |= (b & 0x7F) << shift;
              if (b >= 0) {
                break;
              }
              shift += 7;
            }
          }
          if (sLen < 0 || sLen > fieldEnd - p) {
            return null;
          }
          String s =
              entryTag == MAP_KEY_TAG
                  ? cache.decodeKey(input, p, sLen)
                  : cache.decodeValue(input, p, sLen);
          if (s == null) {
            return null;
          }
          if (entryTag == MAP_KEY_TAG) {
            attrKey = s;
          } else {
            attrVal = s;
          }
          p += sLen;
        }
        if (attributes != null) {
          attributes.put(attrKey, attrVal);
        } else if (attrCount == 0) {
          k0 = attrKey;
          v0 = attrVal;
          attrCount = 1;
        } else if (k0.equals(attrKey)) {
          v0 = attrVal;
        } else if (attrCount == 1) {
          k1 = attrKey;
          v1 = attrVal;
          attrCount = 2;
        } else if (k1.equals(attrKey)) {
          v1 = attrVal;
        } else if (attrCount == 2) {
          k2 = attrKey;
          v2 = attrVal;
          attrCount = 3;
        } else if (k2.equals(attrKey)) {
          v2 = attrVal;
        } else if (attrCount == 3) {
          k3 = attrKey;
          v3 = attrVal;
          attrCount = 4;
        } else if (k3.equals(attrKey)) {
          v3 = attrVal;
        } else {
          attributes = new HashMap<>(16);
          attributes.put(k0, v0);
          attributes.put(k1, v1);
          attributes.put(k2, v2);
          attributes.put(k3, v3);
          attributes.put(attrKey, attrVal);
        }
      } else if (tag == MESSAGE_ID_TAG) {
        String s = decodeAscii(input, pos, len);
        if (s == null) {
          return null;
        }
        messageId = s;
      } else if (tag == ORDERING_KEY_TAG) {
        if (cache == null) {
          cache = DECODE_CACHE.get();
        }
        String s = cache.decodeValue(input, pos, len);
        if (s == null) {
          return null;
        }
        orderingKey = s;
      }
      // Any other length-delimited field (such as publish_time, tag 0x22) is skipped.
      pos = fieldEnd;
    }
    Map<String, String> attrMap;
    if (attributes != null) {
      attrMap = Collections.unmodifiableMap(attributes);
    } else if (attrCount == 0) {
      attrMap = Collections.emptyMap();
    } else if (attrCount == 1) {
      attrMap = Collections.singletonMap(k0, v0);
    } else {
      attrMap = new SmallAttrMap(attrCount, k0, v0, k1, v1, k2, v2, k3, v3);
    }
    return new PubsubMessage(data, attrMap, messageId, orderingKey);
  }

  public static PubsubMessage fromProto(com.google.pubsub.v1.PubsubMessage input) {
    return new PubsubMessage(
        input.getData().toByteArray(),
        input.getAttributesMap(),
        input.getMessageId(),
        input.getOrderingKey());
  }

  // Convert the beam PubsubMessage to a serialized com.google.pubsub.v1.PubsubMessage proto
  // representation.
  public static class ParsePayloadAsPubsubMessageProto
      implements SerializableFunction<PubsubMessage, byte[]> {
    @Override
    public byte[] apply(PubsubMessage input) {
      return toSerializedPubsubMessageProto(input);
    }
  }

  // Convert the serialized PubsubMessage proto to PubsubMessage directly from wire format without
  // intermediate com.google.pubsub.v1.PubsubMessage and ByteString copies.
  public static class ParsePubsubMessageProtoAsPayload
      implements SerializableFunction<byte[], PubsubMessage> {
    @Override
    public PubsubMessage apply(byte[] input) {
      PubsubMessage fast = tryParseAsciiFast(input);
      if (fast != null) {
        return fast;
      }
      try {
        CodedInputStream cis = CodedInputStream.newInstance(input);
        byte[] data = EMPTY_BYTES;
        @Nullable Map<String, String> attributes = null;
        String messageId = "";
        String orderingKey = "";
        int tag;
        while ((tag = cis.readTag()) != 0) {
          switch (tag) {
            case DATA_TAG:
              data = cis.readByteArray();
              break;
            case ATTRIBUTES_TAG:
              int entryLen = cis.readRawVarint32();
              int oldLimit = cis.pushLimit(entryLen);
              String attrKey = "";
              String attrVal = "";
              int entryTag;
              while ((entryTag = cis.readTag()) != 0) {
                if (entryTag == MAP_KEY_TAG) {
                  attrKey = cis.readStringRequireUtf8();
                } else if (entryTag == MAP_VALUE_TAG) {
                  attrVal = cis.readStringRequireUtf8();
                } else {
                  cis.skipField(entryTag);
                }
              }
              cis.popLimit(oldLimit);
              if (attributes == null) {
                attributes = new HashMap<>(4);
              }
              attributes.put(attrKey, attrVal);
              break;
            case MESSAGE_ID_TAG:
              messageId = cis.readStringRequireUtf8();
              break;
            case ORDERING_KEY_TAG:
              orderingKey = cis.readStringRequireUtf8();
              break;
            default:
              cis.skipField(tag);
              break;
          }
        }
        return new PubsubMessage(
            data,
            attributes == null ? Collections.emptyMap() : Collections.unmodifiableMap(attributes),
            messageId,
            orderingKey);
      } catch (IOException e) {
        throw new RuntimeException("Could not decode Pubsub message", e);
      }
    }
  }

  public static class DeserializeBytesIntoPubsubMessagePayloadOnly
      implements SerializableFunction<byte[], PubsubMessage> {

    @Override
    public PubsubMessage apply(byte[] value) {
      return new PubsubMessage(value, ImmutableMap.of());
    }
  }
}
