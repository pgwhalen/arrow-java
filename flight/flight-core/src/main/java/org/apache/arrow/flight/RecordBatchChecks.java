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
import java.util.Iterator;
import java.util.List;
import org.apache.arrow.vector.TypeLayout;
import org.apache.arrow.vector.compression.CompressionUtil;
import org.apache.arrow.vector.ipc.message.ArrowBodyCompression;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.types.pojo.ArrowType;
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
    final Iterator<?> nodes = batch.getNodes().iterator();
    final int[] buffers = {batch.getBuffers().size()};
    final List<Long> variadic = batch.getVariadicBufferCounts();
    final Iterator<Long> variadicCounts =
        variadic == null ? Collections.emptyIterator() : variadic.iterator();
    for (Field field : messageSchema.getFields()) {
      consume(field, nodes, buffers, variadicCounts);
    }
    if (nodes.hasNext() || buffers[0] != 0 || variadicCounts.hasNext()) {
      throw new IllegalArgumentException(
          "Record batch does not match the stream's schema: it has "
              + batch.getNodes().size()
              + " field nodes and "
              + batch.getBuffers().size()
              + " buffers, which is more than the schema has fields and buffers: "
              + messageSchema);
    }
  }

  private static void consume(
      Field field, Iterator<?> nodes, int[] buffers, Iterator<Long> variadicCounts) {
    if (!nodes.hasNext()) {
      throw new IllegalArgumentException(
          "Record batch does not match the stream's schema: no field node for field " + field);
    }
    nodes.next();
    if (field.getDictionary() != null) {
      // In the schema as sent, the field has the dictionary's value type; the batch has indices.
      buffers[0] -= TypeLayout.getTypeBufferCount(field.getDictionary().getIndexType());
      if (buffers[0] < 0) {
        throw new IllegalArgumentException(
            "Record batch does not match the stream's schema: not enough buffers for field "
                + field);
      }
      return;
    }
    ArrowType type = field.getType();
    if (type instanceof ArrowType.ExtensionType) {
      type = ((ArrowType.ExtensionType) type).storageType();
    }
    long count = TypeLayout.getTypeBufferCount(type);
    if (type instanceof ArrowType.Utf8View || type instanceof ArrowType.BinaryView) {
      if (!variadicCounts.hasNext()) {
        throw new IllegalArgumentException(
            "Record batch does not match the stream's schema: no variadic buffer count for "
                + field);
      }
      count += variadicCounts.next();
    }
    buffers[0] -= (int) count;
    if (buffers[0] < 0) {
      throw new IllegalArgumentException(
          "Record batch does not match the stream's schema: not enough buffers for field " + field);
    }
    for (Field child : field.getChildren()) {
      consume(child, nodes, buffers, variadicCounts);
    }
  }
}
