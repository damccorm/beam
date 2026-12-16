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

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;

import com.google.api.services.bigquery.model.TableRow;
import java.util.Arrays;
import java.util.List;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.testing.CoderProperties;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.apache.commons.lang3.StringUtils;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Test case for {@link TableRowJsonCoder}. */
@RunWith(JUnit4.class)
public class TableRowJsonCoderTest {

  private static class TableRowBuilder {
    private TableRow row;

    public TableRowBuilder() {
      row = new TableRow();
    }

    public TableRowBuilder set(String fieldName, Object value) {
      row.set(fieldName, value);
      return this;
    }

    public TableRow build() {
      return row;
    }
  }

  private static final Coder<TableRow> TEST_CODER = TableRowJsonCoder.of();

  private static final List<TableRow> TEST_VALUES =
      Arrays.asList(
          new TableRowBuilder().build(),
          new TableRowBuilder().set("a", "1").build(),
          new TableRowBuilder().set("b", 3.14).build(),
          new TableRowBuilder().set("a", "1").set("b", true).set("c", "hi").build());

  @Test
  public void testDecodeEncodeEqual() throws Exception {
    for (TableRow value : TEST_VALUES) {
      CoderProperties.coderDecodeEncodeEqual(TEST_CODER, value);
    }
  }

  @Test
  public void testLargeRow() throws Exception {
    String val = StringUtils.repeat("BEAM", 10 * 1024 * 1024); // 40 MB
    TableRow testValue = new TableRowBuilder().set("a", val).set("b", "1").build();
    CoderProperties.coderDecodeEncodeEqual(TEST_CODER, testValue);
  }

  /**
   * Generated data to check that the wire format has not changed. To regenerate, see {@link
   * org.apache.beam.sdk.coders.PrintBase64Encodings}.
   */
  private static final List<String> TEST_ENCODINGS =
      Arrays.asList(
          "e30", "eyJhIjoiMSJ9", "eyJiIjozLjE0fQ", "eyJhIjoiMSIsImIiOnRydWUsImMiOiJoaSJ9");

  @Test
  public void testWireFormatEncode() throws Exception {
    CoderProperties.coderEncodesBase64(TEST_CODER, TEST_VALUES, TEST_ENCODINGS);
  }

  @Test
  public void testEncodedTypeDescriptor() throws Exception {
    assertThat(TEST_CODER.getEncodedTypeDescriptor(), equalTo(TypeDescriptor.of(TableRow.class)));
  }

  @Test
  public void testDirectEncodeMatchesJacksonParity() throws Exception {
    TableRow nested =
        new TableRow()
            .set("k1", "v\"\\/\b\f\n\r\t\u0000\u001f")
            .set("utf8", "caf\u00e9 \u4e2d\u6587 \uD83D\uDE80")
            .set("minInt", Integer.MIN_VALUE)
            .set("minLong", Long.MIN_VALUE)
            .set("neg", -42L)
            .set("zero", 0)
            .set("dbl", 1.25)
            .set("flt", 2.5f)
            .set("boolF", false)
            .set("nil", null);
    TableRow row =
        new TableRow()
            .set("nested", nested)
            .set("list", Arrays.asList("a", 1, true, null, new TableRow().set("x", 9)))
            .set("empty", new TableRow());
    java.io.ByteArrayOutputStream directOut = new java.io.ByteArrayOutputStream();
    TEST_CODER.encode(row, directOut, Coder.Context.OUTER);
    String expectedJson = new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(row);
    assertThat(directOut.toString("UTF-8"), equalTo(expectedJson));
    // Verify encoded size matches actual nested length.
    java.io.ByteArrayOutputStream nestedOut = new java.io.ByteArrayOutputStream();
    TEST_CODER.encode(row, nestedOut, Coder.Context.NESTED);
    assertThat(
        ((TableRowJsonCoder) TEST_CODER).getEncodedElementByteSize(row),
        equalTo((long) nestedOut.size()));
    // Also verify fallback path for non-finite doubles.
    TableRow nanRow = new TableRow().set("nan", Double.NaN);
    java.io.ByteArrayOutputStream baos = new java.io.ByteArrayOutputStream();
    TEST_CODER.encode(nanRow, baos, Coder.Context.OUTER);
    assertThat(baos.toString("UTF-8"), equalTo("{\"nan\":\"NaN\"}"));
  }

  @Test
  public void testTryEncodeInsertAllRequestParity() throws Exception {
    com.google.api.services.bigquery.model.TableDataInsertAllRequest.Rows r1 =
        new com.google.api.services.bigquery.model.TableDataInsertAllRequest.Rows()
            .setInsertId("id-1")
            .setJson(
                new TableRow()
                    .set("str", "hello \"world\" \u65e5\u672c\u8a9e")
                    .set("num", 42L)
                    .set("dbl", 1.5)
                    .set("flag", true)
                    .set("nullField", null)
                    .set("nested", new TableRow().set("k", "v").set("omitted", null))
                    .set("arr", Arrays.asList("a", "b")));
    com.google.api.services.bigquery.model.TableDataInsertAllRequest.Rows r2 =
        new com.google.api.services.bigquery.model.TableDataInsertAllRequest.Rows()
            .setJson(new TableRow().set("str", "plain-ascii").set("num", 0));

    java.util.List<com.google.api.services.bigquery.model.TableDataInsertAllRequest.Rows> rows =
        Arrays.asList(r1, r2);
    byte[] direct = TableRowJsonCoder.tryEncodeInsertAllRequest(rows, true, false);
    com.google.api.services.bigquery.model.TableDataInsertAllRequest refReq =
        new com.google.api.services.bigquery.model.TableDataInsertAllRequest()
            .setRows(rows)
            .setSkipInvalidRows(true)
            .setIgnoreUnknownValues(false);
    String refJson =
        org.apache.beam.sdk.extensions.gcp.util.Transport.getJsonFactory().toString(refReq);
    com.fasterxml.jackson.databind.ObjectMapper om =
        new com.fasterxml.jackson.databind.ObjectMapper();
    assertThat(om.readTree(direct), equalTo(om.readTree(refJson)));
  }

  @Test
  public void testDirectSwarStringEncodingAndEncodeWithNewline() throws Exception {
    StringBuilder b64 = new StringBuilder();
    for (int i = 0; i < 64; i++) {
      b64.append("ABCDEFGHIJKLMNOP");
    }
    TableRow row =
        new TableRow()
            .set("short_ascii", "abc_123")
            .set("long_ascii", b64.toString())
            .set(
                "json_quotes",
                "{\"event_id\":\"evt_1234567890\",\"path\":\"C:\\\\tmp\\\\file\\nline2\\t\\b\\f\\r\\u0007\"}")
            .set(
                "utf8_emoji",
                "prefix_longer_than_24_bytes_caf\u00e9_\u65e5\u672c\u8a9e_\uD83D\uDE80_end")
            .set("literal_question", "https://example.com/search?q=beam&sort=\"asc\"&esc=\\")
            .set("question_after_quote", "{\"url\":\"https://example.com/a?b=1&c=2\"}")
            .set("unpaired_surrogate", "prefix_longer_than_24_bytes_before_\uD800_after");

    java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
    TableRowJsonCoder.of().encodeWithNewline(row, out);
    byte[] encoded = out.toByteArray();
    assertThat(encoded[encoded.length - 1], equalTo((byte) '\n'));

    java.io.ByteArrayInputStream in =
        new java.io.ByteArrayInputStream(encoded, 0, encoded.length - 1);
    TableRow decoded =
        TableRowJsonCoder.of().decode(in, org.apache.beam.sdk.coders.Coder.Context.OUTER);
    assertThat(decoded.get("short_ascii"), equalTo(row.get("short_ascii")));
    assertThat(decoded.get("long_ascii"), equalTo(row.get("long_ascii")));
    assertThat(decoded.get("json_quotes"), equalTo(row.get("json_quotes")));
    assertThat(decoded.get("utf8_emoji"), equalTo(row.get("utf8_emoji")));
    assertThat(decoded.get("literal_question"), equalTo(row.get("literal_question")));
    assertThat(decoded.get("question_after_quote"), equalTo(row.get("question_after_quote")));
  }

  @Test
  public void testDecodeLazyPassthroughAndMaterialization() throws Exception {
    TableRowJsonCoder coder = TableRowJsonCoder.of();
    TableRow row =
        new TableRow()
            .set("id", "abc")
            .set("n", 42)
            .set("d", 3.5)
            .set("nested", new TableRow().set("k", "v"))
            .set("tags", Arrays.asList("t1", "t2"));
    java.io.ByteArrayOutputStream encoded = new java.io.ByteArrayOutputStream();
    coder.encode(row, encoded);
    byte[] wire = encoded.toByteArray();

    // 1. Lazy decode retains rawJson for encode, size, and tryEncodeInsertAllRequest.
    TableRow lazy = TableRowJsonCoder.decodeLazy(new java.io.ByteArrayInputStream(wire));
    assertThat(TableRowJsonCoder.rawJsonBytes(lazy) != null, equalTo(true));
    assertThat(coder.getEncodedElementByteSize(lazy), equalTo((long) wire.length));
    java.io.ByteArrayOutputStream reencoded = new java.io.ByteArrayOutputStream();
    coder.encode(lazy, reencoded);
    assertThat(reencoded.toByteArray(), equalTo(wire));
    com.google.api.services.bigquery.model.TableDataInsertAllRequest.Rows reqRow =
        new com.google.api.services.bigquery.model.TableDataInsertAllRequest.Rows()
            .setInsertId("uid-1")
            .setJson(lazy.getUnknownKeys());
    byte[] payload =
        TableRowJsonCoder.tryEncodeInsertAllRequest(
            java.util.Collections.singletonList(reqRow), null, null);
    assertThat(payload != null, equalTo(true));
    assertThat(TableRowJsonCoder.rawJsonBytes(lazy) != null, equalTo(true));
    String payloadStr = new String(payload, java.nio.charset.StandardCharsets.UTF_8);
    assertThat(payloadStr.contains("\"insertId\":\"uid-1\""), equalTo(true));
    assertThat(payloadStr.contains("\"id\":\"abc\""), equalTo(true));

    // 2. Reading/mutating materializes and invalidates rawJson; clone() works via Data.clone.
    TableRow cloned = lazy.clone();
    assertThat(cloned.get("id"), equalTo("abc"));
    assertThat(TableRowJsonCoder.rawJsonBytes(lazy), equalTo(null));
    lazy.set("id", "mutated");
    assertThat(lazy.get("id"), equalTo("mutated"));
    assertThat(cloned.get("id"), equalTo("abc"));
    java.io.ByteArrayOutputStream afterMut = new java.io.ByteArrayOutputStream();
    coder.encode(lazy, afterMut);
    TableRow decodedMut = coder.decode(new java.io.ByteArrayInputStream(afterMut.toByteArray()));
    assertThat(decodedMut.get("id"), equalTo("mutated"));

    // 3. Rows with null values omit null in tryEncodeInsertAllRequest (matching google-api-client).
    TableRow withNull = new TableRow().set("a", "ok").set("b", null);
    java.io.ByteArrayOutputStream nullOut = new java.io.ByteArrayOutputStream();
    coder.encode(withNull, nullOut);
    TableRow lazyNull =
        TableRowJsonCoder.decodeLazy(new java.io.ByteArrayInputStream(nullOut.toByteArray()));
    assertThat(TableRowJsonCoder.rawJsonBytes(lazyNull) != null, equalTo(true));
    com.google.api.services.bigquery.model.TableDataInsertAllRequest.Rows nullReqRow =
        new com.google.api.services.bigquery.model.TableDataInsertAllRequest.Rows()
            .setJson(lazyNull.getUnknownKeys());
    byte[] nullPayload =
        TableRowJsonCoder.tryEncodeInsertAllRequest(
            java.util.Collections.singletonList(nullReqRow), null, null);
    String nullPayloadStr = new String(nullPayload, java.nio.charset.StandardCharsets.UTF_8);
    assertThat(nullPayloadStr.contains("\"a\":\"ok\""), equalTo(true));
    assertThat(nullPayloadStr.contains("\"b\""), equalTo(false));

    // 4. Rows containing "f" decode eagerly so TableRow.getF() is populated.
    TableRow withF =
        new TableRow()
            .setF(
                java.util.Collections.singletonList(
                    new com.google.api.services.bigquery.model.TableCell().setV("cell")));
    java.io.ByteArrayOutputStream fOut = new java.io.ByteArrayOutputStream();
    coder.encode(withF, fOut);
    TableRow decodedF =
        TableRowJsonCoder.decodeLazy(new java.io.ByteArrayInputStream(fOut.toByteArray()));
    assertThat(TableRowJsonCoder.rawJsonBytes(decodedF), equalTo(null));
    assertThat(decodedF.getF() != null, equalTo(true));
    assertThat(
        decodedF, equalTo(coder.decode(new java.io.ByteArrayInputStream(fOut.toByteArray()))));

    // 5. Top-level null decodes to null.
    java.io.ByteArrayOutputStream topNullOut = new java.io.ByteArrayOutputStream();
    coder.encode(null, topNullOut);
    assertThat(
        TableRowJsonCoder.decodeLazy(new java.io.ByteArrayInputStream(topNullOut.toByteArray())),
        equalTo(null));
  }

  @Test
  public void testSwarAsciiJsonStringEncodingEdgeCases() throws Exception {
    TableRowJsonCoder coder = TableRowJsonCoder.of();
    String prefix16 = "0123456789abcdef";
    String prefix24 = "0123456789abcdefghijklmn";
    String[] cases =
        new String[] {
          "",
          "short",
          "0123456789abcde", // 15
          prefix16, // 16
          prefix16 + "g", // 17
          prefix24, // 24
          prefix24 + "opqrstuv", // 32
          prefix16 + "\"quoted\"",
          prefix16 + "back\\slash",
          prefix16 + "question?mark?end",
          prefix16 + "\n\r\t\b\f\u0001\u001f",
          prefix16 + "latin1-\u00e9-\u00ff-\u0080",
          prefix16 + "bmp-\u4e2d\u6587-end",
          prefix16 + "emoji-\uD83D\uDE00-tail",
          "\"0123456789abcdef0123456789",
          "?0123456789abcdef0123456789",
          "\u00e90123456789abcdef0123456789",
          "\uD83D\uDE000123456789abcdef0123456789",
          prefix24 + "0123456" + "\uD83D\uDE00" + "?",
          "A".repeat(320),
          "A".repeat(319) + "?",
          "A".repeat(319) + "\u00ff",
          "A".repeat(319) + "\u001f",
          "A".repeat(319) + "\"",
          "A".repeat(319) + "\\",
        };
    for (String s : cases) {
      TableRow row = new TableRow().set("v", s);
      java.io.ByteArrayOutputStream baos = new java.io.ByteArrayOutputStream();
      coder.encode(row, baos);
      TableRow decoded = coder.decode(new java.io.ByteArrayInputStream(baos.toByteArray()));
      assertThat("round-trip mismatch for len=" + s.length(), decoded.get("v"), equalTo(s));
    }
  }
}
