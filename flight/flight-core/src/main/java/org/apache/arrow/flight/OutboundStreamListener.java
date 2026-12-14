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

import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.types.pojo.Schema;

/** An interface for writing data to a peer, client or server. */
public interface OutboundStreamListener {

  /**
   * A hint indicating whether the client is ready to receive data without excessive buffering.
   *
   * <p>Writers should poll this flag before sending data to respect backpressure from the client
   * and avoid sending data faster than the client can handle. Ignoring this flag may mean that the
   * server will start consuming excessive amounts of memory, as it may buffer messages in memory.
   */
  boolean isReady();

  /**
   * Set a callback for when the listener is ready for new calls to putNext(), i.e. {@link
   * #isReady()} has become true.
   *
   * <p>Note that this callback may only be called some time after {@link #isReady()} becomes true,
   * and may never be called if all executor threads on the server are busy, or the RPC method body
   * is implemented in a blocking fashion. Note that isReady() must still be checked after the
   * callback is run as it may have been run spuriously.
   */
  default void setOnReadyHandler(Runnable handler) {
    throw new UnsupportedOperationException("Not yet implemented.");
  }

  /**
   * Start sending data, using the schema of the given {@link VectorSchemaRoot}.
   *
   * <p>This method must be called before all others, except {@link #putMetadata(ArrowBuf)}.
   */
  default void start(VectorSchemaRoot root) {
    start(root, null, IpcOption.DEFAULT);
  }

  /**
   * Start sending data, using the schema of the given {@link VectorSchemaRoot}.
   *
   * <p>This method must be called before all others, except {@link #putMetadata(ArrowBuf)}.
   */
  default void start(VectorSchemaRoot root, DictionaryProvider dictionaries) {
    start(root, dictionaries, IpcOption.DEFAULT);
  }

  /**
   * Start sending data, using the schema of the given {@link VectorSchemaRoot}.
   *
   * <p>This method must be called before all others, except {@link #putMetadata(ArrowBuf)}.
   *
   * <p>Record batch and dictionary batch bodies can be compressed by passing e.g. {@code
   * IpcOption.DEFAULT.withCompression(CompressionUtil.CodecType.ZSTD)}.
   */
  void start(VectorSchemaRoot root, DictionaryProvider dictionaries, IpcOption option);

  /**
   * Start sending data with the given schema, without a {@link VectorSchemaRoot}: record batches
   * are then sent with {@link #putNext(ArrowRecordBatch, ArrowBuf)}, e.g. batches compressed in
   * advance.
   *
   * <p>This method must be called before all others, except {@link #putMetadata(ArrowBuf)}. The
   * schema and dictionary batches are written as by {@link #start(VectorSchemaRoot,
   * DictionaryProvider, IpcOption)}; in particular, dictionaries are compressed with the codec of
   * {@code option}.
   *
   * @param schema The schema, with dictionary-encoded fields as their indices, as in a {@link
   *     VectorSchemaRoot}.
   * @param dictionaries The dictionaries of the dictionary-encoded fields. May be null if there are
   *     none.
   */
  default void start(Schema schema, DictionaryProvider dictionaries, IpcOption option) {
    throw new UnsupportedOperationException("Not yet implemented.");
  }

  /**
   * Send the current contents of the associated {@link VectorSchemaRoot}.
   *
   * <p>This will not necessarily block until the message is actually sent; it may buffer messages
   * in memory. Use {@link #isReady()} to check if there is backpressure and avoid excessive
   * buffering.
   */
  void putNext();

  /**
   * Send the current contents of the associated {@link VectorSchemaRoot} alongside
   * application-defined metadata.
   *
   * @param metadata The metadata to send. Ownership of the buffer is transferred to the Flight
   *     implementation.
   */
  void putNext(ArrowBuf metadata);

  /**
   * Send a record batch as is, alongside application-defined metadata, rather than the contents of
   * the associated {@link VectorSchemaRoot}. Use it to send batches that the application already
   * has as {@link ArrowRecordBatch}es, e.g. compressed in advance, cached, or read from an IPC
   * stream, without loading them into a root.
   *
   * <p>The batch's body is sent unchanged. If it is compressed, it is sent with its own codec,
   * which need not be the one the stream was started with: in Arrow IPC each record batch says how
   * it is compressed. If it is not compressed, it is not compressed here either.
   *
   * <p>The batch must match the stream's schema, with dictionary-encoded fields as their indices.
   * Its field nodes and buffers are checked against the schema, but not its data.
   *
   * <p>Flight treats the batch as it treats the root's contents in {@link #putNext(ArrowBuf)}: the
   * caller keeps ownership, and may close the batch or send it again (e.g. on another call) once
   * this returns. With zero-copy writes (see {@link #setUseZeroCopy(boolean)}), it must not modify
   * the batch's buffers afterwards. This may be called whether the stream was started with a root
   * or with a schema.
   *
   * <p>There is deliberately no {@code putNext(ArrowRecordBatch)}: it would make the existing
   * {@code putNext(null)} ambiguous.
   *
   * @param metadata The metadata to send, or null. Ownership of the buffer is transferred to the
   *     Flight implementation, even if this throws.
   * @throws IllegalArgumentException if the batch does not match the stream's schema.
   */
  default void putNext(ArrowRecordBatch batch, ArrowBuf metadata) {
    throw new UnsupportedOperationException("Not yet implemented.");
  }

  /**
   * Send a pure metadata message without any associated data.
   *
   * <p>This may be called without starting the stream.
   */
  void putMetadata(ArrowBuf metadata);

  /**
   * Indicate an error to the client. Terminates the stream; do not call {@link #completed()}
   * afterwards.
   */
  void error(Throwable ex);

  /** Indicate that transmission is finished. */
  void completed();

  /**
   * Toggle whether to use the zero-copy write optimization.
   *
   * <p>By default or when disabled, Arrow may copy data into a buffer for the underlying
   * implementation to send. When enabled, Arrow will instead try to directly enqueue the Arrow
   * buffer for sending. Not all implementations support this optimization, so even if enabled, you
   * may not see a difference.
   *
   * <p>In this mode, buffers must not be reused after they are written with {@link #putNext()}. For
   * example, you would have to call {@link VectorSchemaRoot#allocateNew()} after every call to
   * {@link #putNext()}. Hence, this is not enabled by default.
   *
   * <p>The default value can be toggled globally by setting the JVM property
   * arrow.flight.enable_zero_copy_write or the environment variable
   * ARROW_FLIGHT_ENABLE_ZERO_COPY_WRITE.
   */
  default void setUseZeroCopy(boolean enabled) {}
}
