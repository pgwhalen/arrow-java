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

import java.util.Collections;
import java.util.List;
import org.apache.arrow.vector.TypeLayout;
import org.apache.arrow.vector.compression.CompressionUtil;
import org.apache.arrow.vector.ipc.message.ArrowBodyCompression;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;

/**
 * Cheap structural checks for a record batch that an application hands to Flight directly.
 *
 * <p>Flight cannot look at the data (it may be compressed), but it can check what the reader will
 * check first: that the batch has one field node per field and the buffer count each type needs, as
 * {@code VectorLoader} does, and that its codec is one the format defines. A batch that fails them
 * would otherwise be sent, and only fail on the peer, far from the bug.
 */
final class RecordBatchChecks {
  private RecordBatchChecks() {}

  /**
   * Check that a batch has the field nodes and buffers of a schema, and a known codec.
   *
   * @param messageSchema the schema as sent, in which a dictionary-encoded field has the
   *     dictionary's value type; the batch has its indices.
   */
  static void check(Schema messageSchema, ArrowRecordBatch batch) {
    final ArrowBodyCompression compression = batch.getBodyCompression();
    final CompressionUtil.CodecType codec =
        CompressionUtil.CodecType.fromCompressionType(compression.getCodec());
    if (codec.getType() != compression.getCodec()) {
      throw new IllegalArgumentException(
          "Record batch has an unknown compression codec: " + compression.getCodec());
    }

    final SchemaLayout expected = new SchemaLayout();
    for (Field field : messageSchema.getFields()) {
      expected.countField(field);
    }
    final List<Long> variadicBufferCounts =
        batch.getVariadicBufferCounts() == null
            ? Collections.emptyList()
            : batch.getVariadicBufferCounts();
    if (batch.getNodes().size() != expected.fieldNodes) {
      throw mismatch(
          messageSchema,
          "it has " + batch.getNodes().size() + " field nodes, not " + expected.fieldNodes);
    }
    if (variadicBufferCounts.size() != expected.variadicFields) {
      throw mismatch(
          messageSchema,
          "it has "
              + variadicBufferCounts.size()
              + " variadic buffer counts, not "
              + expected.variadicFields);
    }
    // As in VectorLoader, each view field has its fixed buffers, then as many variadic buffers as
    // its variadic buffer count says.
    long buffers = expected.fixedBuffers;
    for (long count : variadicBufferCounts) {
      buffers += count;
    }
    if (batch.getBuffers().size() != buffers) {
      throw mismatch(
          messageSchema, "it has " + batch.getBuffers().size() + " buffers, not " + buffers);
    }
  }

  /** The field nodes and buffers that a schema calls for, counted over every field and child. */
  private static final class SchemaLayout {
    private int fieldNodes;
    // Buffers of the types with a fixed buffer count, and the fixed buffers of the others.
    private long fixedBuffers;
    // Fields without a fixed buffer count (view types), each with a variadic buffer count.
    private int variadicFields;

    /** Count the field nodes and buffers that a field and its children call for. */
    private void countField(Field field) {
      fieldNodes++;
      if (field.getDictionary() != null) {
        // In the schema as sent, the field has the dictionary's value type; the batch has indices.
        fixedBuffers += TypeLayout.getTypeBufferCount(field.getDictionary().getIndexType());
        return;
      }
      // TypeLayout sees through extension types to their storage.
      fixedBuffers += TypeLayout.getTypeBufferCount(field.getType());
      if (!TypeLayout.getTypeLayout(field.getType()).isFixedBufferCount()) {
        variadicFields++;
      }
      for (Field child : field.getChildren()) {
        countField(child);
      }
    }
  }

  private static IllegalArgumentException mismatch(Schema messageSchema, String detail) {
    return new IllegalArgumentException(
        "Record batch does not match the stream's schema: "
            + detail
            + ". Schema: "
            + messageSchema);
  }
}
