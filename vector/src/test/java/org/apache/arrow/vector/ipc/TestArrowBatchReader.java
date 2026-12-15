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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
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
import java.util.Optional;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.compression.CompressionCodec;
import org.apache.arrow.vector.compression.CompressionUtil.CodecType;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.message.ArrowDictionaryBatch;
import org.apache.arrow.vector.ipc.message.ArrowMessage;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.ByteArrayReadableSeekableByteChannel;
import org.junit.jupiter.api.Test;

/**
 * An {@link ArrowBatchReader} loads the messages of a {@link ArrowBatchReader.MessageInput}, and
 * the same messages can be passed on as they are to an {@link ArrowBatchWriter}.
 */
public class TestArrowBatchReader extends BaseFileTest {

  private static final int BATCHES = 3;
  private static final int ROWS = 10;
  private static final String[] VALUES = {"a", "b", "c"};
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
  private static final IpcOption COMPRESSED = IpcOption.DEFAULT.withCompression(CodecType.ZSTD);
  private static final CompressionCodec.Factory FACTORY =
      TestArrowWriterCompressionOption.IDENTITY_FACTORY;

  @Test
  public void testReadStreamInput() throws Exception {
    final byte[] stream = write(/* file */ false);
    try (ArrowBatchReader reader =
        new ArrowBatchReader(
            new ArrowStreamMessageInput(new ByteArrayInputStream(stream), allocator),
            allocator,
            FACTORY)) {
      verify(reader);
    }
  }

  @Test
  public void testReadFileInput() throws Exception {
    final byte[] file = write(/* file */ true);
    try (ArrowBatchReader reader =
        new ArrowBatchReader(
            new ArrowFileMessageInput(new ByteArrayReadableSeekableByteChannel(file), allocator),
            allocator,
            FACTORY)) {
      verify(reader);
    }
  }

  /** An input returns the messages as they were written: compressed, dictionary first. */
  @Test
  public void testInputReturnsMessagesAsRead() throws Exception {
    for (boolean file : new boolean[] {false, true}) {
      try (ArrowBatchReader.MessageInput input = input(write(file))) {
        assertEquals(
            SCHEMA.getFields().get(1).getDictionary(),
            input.readSchema().getFields().get(1).getDictionary());
        try (ArrowMessage first = input.readNext()) {
          assertTrue(first instanceof ArrowDictionaryBatch);
          assertEquals(
              CodecType.ZSTD.getType(),
              ((ArrowDictionaryBatch) first).getDictionary().getBodyCompression().getCodec());
        }
        for (int b = 0; b < BATCHES; b++) {
          try (ArrowMessage batch = input.readNext()) {
            assertEquals(
                CodecType.ZSTD.getType(),
                ((ArrowRecordBatch) batch).getBodyCompression().getCodec());
          }
        }
        assertNull(input.readNext());
      }
    }
  }

  /**
   * Any input piped to any output: the messages of an IPC file, passed on as they are by an
   * ArrowBatchWriter, written as an IPC stream, which reads back the same, still compressed.
   */
  @Test
  public void testPipeFileToStream() throws Exception {
    final ByteArrayOutputStream copy = new ByteArrayOutputStream();
    try (ArrowBatchReader.MessageInput input = input(write(/* file */ true));
        MessagePipe pipe = new MessagePipe(input);
        WriteChannel out = new WriteChannel(Channels.newChannel(copy))) {
      pipe.start(new StreamOutput(out));
      while (pipe.hasNextBatch()) {
        pipe.writeBatch();
      }
      ArrowStreamWriter.writeEndOfStream(out, IpcOption.DEFAULT);
    }
    try (ArrowBatchReader.MessageInput input =
        new ArrowStreamMessageInput(new ByteArrayInputStream(copy.toByteArray()), allocator)) {
      input.readSchema();
      ArrowMessage message;
      while ((message = input.readNext()) != null) {
        try (ArrowMessage m = message) {
          final ArrowRecordBatch batch =
              m instanceof ArrowDictionaryBatch
                  ? ((ArrowDictionaryBatch) m).getDictionary()
                  : (ArrowRecordBatch) m;
          assertEquals(CodecType.ZSTD.getType(), batch.getBodyCompression().getCodec());
        }
      }
    }
    try (ArrowStreamReader reader =
        new ArrowStreamReader(new ByteArrayInputStream(copy.toByteArray()), allocator, FACTORY)) {
      verify(reader);
    }
  }

  /** Writes the messages of an input as they are, one record batch per writeBatch(). */
  static final class MessagePipe extends ArrowBatchWriter {
    private final ArrowBatchReader.MessageInput input;
    private final List<ArrowMessage> next = new ArrayList<>();
    private boolean hasBatch;

    MessagePipe(ArrowBatchReader.MessageInput input) throws IOException {
      super(input.readSchema(), IpcOption.DEFAULT);
      this.input = input;
    }

    /** Reads ahead to the next record batch, and any dictionary batches before it. */
    boolean hasNextBatch() throws IOException {
      while (!hasBatch) {
        final ArrowMessage message = input.readNext();
        if (message == null) {
          return false;
        }
        next.add(message);
        hasBatch = message instanceof ArrowRecordBatch;
      }
      return true;
    }

    @Override
    public void writeBatch() throws IOException {
      if (!hasNextBatch()) {
        throw new IllegalStateException("No more batches");
      }
      try {
        for (ArrowMessage message : next) {
          writeMessage(message);
        }
      } finally {
        closeAll();
        hasBatch = false;
      }
    }

    private void closeAll() {
      for (ArrowMessage message : next) {
        try {
          message.close();
        } catch (Exception e) {
          throw new RuntimeException(e);
        }
      }
      next.clear();
    }

    @Override
    public void close() {
      closeAll();
      super.close();
    }
  }

  /** Serializes messages as an IPC stream, as they are. */
  private static final class StreamOutput implements ArrowBatchWriter.MessageOutput {
    private final WriteChannel out;

    StreamOutput(WriteChannel out) {
      this.out = out;
    }

    @Override
    public void writeSchema(Schema schema, IpcOption option) throws IOException {
      MessageSerializer.serialize(out, schema, option);
    }

    @Override
    public void writeDictionaryBatch(
        ArrowDictionaryBatch batch, IpcOption option, CompressionCodec codec) throws IOException {
      assertNull(codec);
      MessageSerializer.serialize(out, batch, option);
    }

    @Override
    public void writeRecordBatch(ArrowRecordBatch batch, IpcOption option, CompressionCodec codec)
        throws IOException {
      assertNull(codec);
      MessageSerializer.serialize(out, batch, option);
    }
  }

  private ArrowBatchReader.MessageInput input(byte[] ipc) {
    return ipc.length > 6 && new String(ipc, 0, 6, StandardCharsets.US_ASCII).equals("ARROW1")
        ? new ArrowFileMessageInput(new ByteArrayReadableSeekableByteChannel(ipc), allocator)
        : new ArrowStreamMessageInput(new ByteArrayInputStream(ipc), allocator);
  }

  /** An IPC file or stream of SCHEMA, compressed. */
  private byte[] write(boolean file) throws IOException {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (VectorSchemaRoot root = VectorSchemaRoot.create(SCHEMA, allocator);
        DictionaryProvider.MapDictionaryProvider provider = dictionaries();
        ArrowWriter writer =
            file
                ? new ArrowFileWriter(
                    root,
                    provider,
                    Channels.newChannel(out),
                    null,
                    COMPRESSED,
                    FACTORY,
                    CodecType.ZSTD,
                    Optional.empty())
                : new ArrowStreamWriter(
                    root,
                    provider,
                    Channels.newChannel(out),
                    COMPRESSED,
                    FACTORY,
                    CodecType.ZSTD,
                    Optional.empty())) {
      writer.start();
      for (int b = 0; b < BATCHES; b++) {
        fill(root, b);
        writer.writeBatch();
      }
      writer.end();
    }
    return out.toByteArray();
  }

  private void verify(ArrowBatchReader reader) throws IOException {
    for (int b = 0; b < BATCHES; b++) {
      assertTrue(reader.loadNextBatch());
      final VectorSchemaRoot root = reader.getVectorSchemaRoot();
      assertEquals(ROWS, root.getRowCount());
      for (int row = 0; row < ROWS; row++) {
        assertEquals(b * ROWS + row, ((IntVector) root.getVector("i")).get(row));
        assertEquals((row + b) % VALUES.length, ((IntVector) root.getVector("encoded")).get(row));
      }
    }
    assertFalse(reader.loadNextBatch());
    final VarCharVector dictionary = (VarCharVector) reader.lookup(ENCODING.getId()).getVector();
    for (int i = 0; i < VALUES.length; i++) {
      assertEquals(VALUES[i], dictionary.getObject(i).toString());
    }
  }

  private static void fill(VectorSchemaRoot root, int batch) {
    final IntVector ints = (IntVector) root.getVector("i");
    final IntVector indices = (IntVector) root.getVector("encoded");
    ints.allocateNew(ROWS);
    indices.allocateNew(ROWS);
    for (int row = 0; row < ROWS; row++) {
      ints.set(row, batch * ROWS + row);
      indices.set(row, (row + batch) % VALUES.length);
    }
    ints.setValueCount(ROWS);
    indices.setValueCount(ROWS);
    root.setRowCount(ROWS);
  }

  private DictionaryProvider.MapDictionaryProvider dictionaries() {
    final VarCharVector values = new VarCharVector("dictionary", allocator);
    values.allocateNew();
    for (int i = 0; i < VALUES.length; i++) {
      values.setSafe(i, VALUES[i].getBytes(StandardCharsets.UTF_8));
    }
    values.setValueCount(VALUES.length);
    final DictionaryProvider.MapDictionaryProvider provider =
        new DictionaryProvider.MapDictionaryProvider();
    provider.put(new Dictionary(values, ENCODING));
    return provider;
  }
}
