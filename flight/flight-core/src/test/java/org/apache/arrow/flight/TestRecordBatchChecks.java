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
package org.apache.arrow.flight;

import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.stream.Stream;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.VectorUnloader;
import org.apache.arrow.vector.compression.CompressionUtil;
import org.apache.arrow.vector.compression.CompressionUtil.CodecType;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryProvider.MapDictionaryProvider;
import org.apache.arrow.vector.ipc.message.ArrowBodyCompression;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.UnionMode;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** The checks agree with what {@link VectorUnloader} produces, for every kind of layout. */
public class TestRecordBatchChecks {
  private static final DictionaryEncoding ENCODING =
      new DictionaryEncoding(3L, false, new ArrowType.Int(16, true));

  private BufferAllocator allocator;

  @BeforeEach
  public void setUp() {
    allocator = new RootAllocator();
  }

  @AfterEach
  public void tearDown() {
    allocator.close();
  }

  static Stream<Field> fields() {
    final Field utf8 = Field.nullable("s", ArrowType.Utf8.INSTANCE);
    final Field int32 = Field.nullable("i", new ArrowType.Int(32, true));
    return Stream.of(
        int32,
        Field.notNullable("b", ArrowType.Bool.INSTANCE),
        utf8,
        Field.nullable("ls", ArrowType.LargeUtf8.INSTANCE),
        Field.nullable("v", ArrowType.Utf8View.INSTANCE),
        Field.nullable("bv", ArrowType.BinaryView.INSTANCE),
        Field.nullable("d", new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)),
        new Field("l", FieldType.nullable(ArrowType.List.INSTANCE), List.of(utf8)),
        new Field("lv", FieldType.nullable(ArrowType.ListView.INSTANCE), List.of(int32)),
        new Field("f", FieldType.nullable(new ArrowType.FixedSizeList(2)), List.of(int32)),
        new Field(
            "st",
            FieldType.nullable(ArrowType.Struct.INSTANCE),
            List.of(
                int32,
                new Field("inner", FieldType.nullable(ArrowType.List.INSTANCE), List.of(utf8)))),
        new Field(
            "su",
            FieldType.nullable(new ArrowType.Union(UnionMode.Sparse, new int[] {0, 1})),
            List.of(int32, utf8)),
        new Field(
            "du",
            FieldType.nullable(new ArrowType.Union(UnionMode.Dense, new int[] {0, 1})),
            List.of(int32, utf8)),
        new Field("n", FieldType.nullable(ArrowType.Null.INSTANCE), Collections.emptyList()));
  }

  @ParameterizedTest
  @MethodSource("fields")
  public void testMatchesUnloader(Field field) {
    final Schema schema = new Schema(List.of(field, Field.nullable("x", ArrowType.Utf8.INSTANCE)));
    try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
      root.allocateNew();
      root.setRowCount(3);
      for (CodecType codec : List.of(CodecType.NO_COMPRESSION, CodecType.ZSTD)) {
        try (ArrowRecordBatch batch = unload(root, codec)) {
          RecordBatchChecks.check(schema, batch);
          // A batch of another schema does not pass.
          final Schema other = new Schema(List.of(Field.nullable("y", ArrowType.Utf8.INSTANCE)));
          assertThrows(IllegalArgumentException.class, () -> RecordBatchChecks.check(other, batch));
          final Schema longer = new Schema(List.of(field, field, field));
          assertThrows(
              IllegalArgumentException.class, () -> RecordBatchChecks.check(longer, batch));
        }
      }
    }
  }

  /** In the schema as sent, a dictionary field has the value type; the batch has the indices. */
  @Test
  public void testDictionaryEncodedField() throws Exception {
    final Schema inMemory =
        new Schema(
            List.of(
                new Field(
                    "e",
                    new FieldType(true, ENCODING.getIndexType(), ENCODING),
                    Collections.emptyList())));
    try (VectorSchemaRoot root = VectorSchemaRoot.create(inMemory, allocator);
        MapDictionaryProvider provider = new MapDictionaryProvider()) {
      final VarCharVector values = new VarCharVector("values", allocator);
      values.allocateNew();
      values.setValueCount(0);
      provider.put(new Dictionary(values, ENCODING));
      final Schema sent = DictionaryUtils.generateSchema(inMemory, provider, new HashSet<>());
      root.allocateNew();
      root.setRowCount(2);
      try (ArrowRecordBatch batch = unload(root, CodecType.NO_COMPRESSION)) {
        RecordBatchChecks.check(sent, batch);
      }
    }
  }

  @Test
  public void testUnknownCodec() {
    final Schema schema = new Schema(List.of(Field.nullable("i", new ArrowType.Int(32, true))));
    try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
      root.allocateNew();
      root.setRowCount(1);
      try (ArrowRecordBatch batch = unload(root, CodecType.NO_COMPRESSION);
          ArrowRecordBatch unknown =
              new ArrowRecordBatch(
                  batch.getLength(),
                  batch.getNodes(),
                  batch.getBuffers(),
                  new ArrowBodyCompression((byte) 42, (byte) 0))) {
        assertThrows(
            IllegalArgumentException.class, () -> RecordBatchChecks.check(schema, unknown));
      }
    }
  }

  private static ArrowRecordBatch unload(VectorSchemaRoot root, CodecType codec) {
    final IpcOption option =
        codec == CodecType.NO_COMPRESSION
            ? IpcOption.DEFAULT
            : IpcOption.DEFAULT.withCompression(codec);
    return new VectorUnloader(root, true, CompressionUtil.createCodec(option), true)
        .getRecordBatch();
  }
}
