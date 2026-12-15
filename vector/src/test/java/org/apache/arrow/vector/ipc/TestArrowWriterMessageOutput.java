/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.arrow.vector.ipc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.VectorUnloader;
import org.apache.arrow.vector.compression.CompressionCodec;
import org.apache.arrow.vector.compression.CompressionUtil.CodecType;
import org.apache.arrow.vector.compression.NoCompressionCodec;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.message.ArrowDictionaryBatch;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;

/**
 * An {@link ArrowWriter} constructed without a channel writes its messages to the {@link
 * ArrowWriter.MessageOutput} it is started with.
 */
public class TestArrowWriterMessageOutput extends BaseFileTest {

  private static final DictionaryEncoding ENCODING =
      new DictionaryEncoding(1L, false, new ArrowType.Int(32, true));
  private static final Schema SCHEMA =
      new Schema(
          Arrays.asList(
              Field.nullable("i", new ArrowType.Int(32, true)),
              new Field(
                  "encoded",
                  new FieldType(true, new ArrowType.Int(32, true), ENCODING),
                  Collections.emptyList())));

  /** Records what it is given. */
  private static final class RecordingOutput implements ArrowWriter.MessageOutput {
    final List<String> messages = new ArrayList<>();
    Schema schema;
    CompressionCodec dictionaryCodec;
    final List<CompressionCodec> batchCodecs = new ArrayList<>();
    final List<Byte> batchCompression = new ArrayList<>();

    @Override
    public void writeSchema(Schema schema, IpcOption option) {
      messages.add("schema");
      this.schema = schema;
    }

    @Override
    public void writeDictionaryBatch(
        ArrowDictionaryBatch batch, IpcOption option, CompressionCodec codec) {
      messages.add("dictionary");
      dictionaryCodec = codec;
      assertEquals(
          NoCompressionCodec.DEFAULT_BODY_COMPRESSION.getCodec(),
          batch.getDictionary().getBodyCompression().getCodec());
    }

    @Override
    public void writeRecordBatch(ArrowRecordBatch batch, IpcOption option, CompressionCodec codec) {
      messages.add("batch");
      batchCodecs.add(codec);
      batchCompression.add(batch.getBodyCompression().getCodec());
    }

    @Override
    public long bytesWritten() {
      return 10L * messages.size();
    }
  }

  @Test
  public void testOutputGetsUncompressedBodiesAndCodec() throws Exception {
    final RecordingOutput output = new RecordingOutput();
    try (VectorSchemaRoot root = VectorSchemaRoot.create(SCHEMA, allocator);
        DictionaryProvider.MapDictionaryProvider provider = dictionaries();
        ArrowStreamWriter writer =
            new ArrowStreamWriter(
                root,
                provider,
                IpcOption.DEFAULT.withCompression(CodecType.ZSTD),
                TestArrowWriterCompressionOption.IDENTITY_FACTORY)) {
      assertEquals(0, writer.bytesWritten());
      // Not started with an output, it has nowhere to write.
      assertThrows(IllegalStateException.class, writer::start);
      assertThrows(IllegalStateException.class, writer::writeBatch);

      writer.start(output);
      assertThrows(IllegalStateException.class, () -> writer.start(new RecordingOutput()));
      fill(root);
      writer.writeBatch();
      try (ArrowRecordBatch asIs = new ArrowRecordBatch(0, List.of(), List.of())) {
        // Not a batch of the schema, but the writer does not check: it is passed on as it is.
        writer.writeBatch(asIs);
      }
      writer.end();
      // As the output counts.
      assertEquals(40, writer.bytesWritten());
    }
    // No framing: end() writes nothing.
    assertEquals(Arrays.asList("schema", "dictionary", "batch", "batch"), output.messages);
    // In message format: the dictionary-encoded field has the dictionary's value type.
    assertEquals(new ArrowType.Utf8(), output.schema.getFields().get(1).getType());
    assertEquals(CodecType.ZSTD, output.dictionaryCodec.getCodecType());
    assertEquals(CodecType.ZSTD, output.batchCodecs.get(0).getCodecType());
    assertEquals(
        NoCompressionCodec.DEFAULT_BODY_COMPRESSION.getCodec(),
        (byte) output.batchCompression.get(0));
    assertNull(output.batchCodecs.get(1));
  }

  /** A writer without a channel can be closed without being started. */
  @Test
  public void testCloseUnstarted() throws Exception {
    try (VectorSchemaRoot root = VectorSchemaRoot.create(SCHEMA, allocator);
        DictionaryProvider.MapDictionaryProvider provider = dictionaries()) {
      new ArrowStreamWriter(root, provider, IpcOption.DEFAULT).close();
    }
  }

  /** A writer with a channel writes to it, and cannot be started with an output. */
  @Test
  public void testChannelWriterRejectsOutput() throws Exception {
    final Schema schema = new Schema(Collections.singletonList(SCHEMA.getFields().get(0)));
    try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator);
        ArrowStreamWriter writer =
            new ArrowStreamWriter(root, null, Channels.newChannel(new ByteArrayOutputStream()))) {
      assertThrows(IllegalStateException.class, () -> writer.start(new RecordingOutput()));
    }
  }

  /** With a channel, a batch given as it is is written to the channel. */
  @Test
  public void testWriteBatchAsIsToChannel() throws Exception {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    final Schema schema = new Schema(Collections.singletonList(SCHEMA.getFields().get(0)));
    try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator);
        ArrowStreamWriter writer =
            new ArrowStreamWriter(root, null, Channels.newChannel(out), IpcOption.DEFAULT) {
              @Override
              public void writeBatch() throws IOException {
                try (VectorSchemaRoot other = VectorSchemaRoot.create(schema, allocator)) {
                  final IntVector ints = (IntVector) other.getVector(0);
                  ints.allocateNew(2);
                  ints.set(0, 41);
                  ints.set(1, 42);
                  ints.setValueCount(2);
                  other.setRowCount(2);
                  try (ArrowRecordBatch batch = new VectorUnloader(other).getRecordBatch()) {
                    writeBatch(batch);
                  }
                }
              }
            }) {
      writer.start();
      writer.writeBatch();
      writer.end();
    }
    try (ArrowStreamReader reader =
        new ArrowStreamReader(new ByteArrayInputStream(out.toByteArray()), allocator)) {
      assertTrue(reader.loadNextBatch());
      final IntVector ints = (IntVector) reader.getVectorSchemaRoot().getVector(0);
      assertEquals(41, ints.get(0));
      assertEquals(42, ints.get(1));
    }
  }

  private void fill(VectorSchemaRoot root) {
    final IntVector ints = (IntVector) root.getVector("i");
    final IntVector indices = (IntVector) root.getVector("encoded");
    ints.allocateNew(3);
    indices.allocateNew(3);
    for (int row = 0; row < 3; row++) {
      ints.set(row, row);
      indices.set(row, row % 2);
    }
    ints.setValueCount(3);
    indices.setValueCount(3);
    root.setRowCount(3);
  }

  private DictionaryProvider.MapDictionaryProvider dictionaries() {
    final VarCharVector values = new VarCharVector("dictionary", allocator);
    values.allocateNew();
    values.setSafe(0, "a".getBytes(StandardCharsets.UTF_8));
    values.setSafe(1, "b".getBytes(StandardCharsets.UTF_8));
    values.setValueCount(2);
    final DictionaryProvider.MapDictionaryProvider provider =
        new DictionaryProvider.MapDictionaryProvider();
    provider.put(new Dictionary(values, ENCODING));
    return provider;
  }
}
