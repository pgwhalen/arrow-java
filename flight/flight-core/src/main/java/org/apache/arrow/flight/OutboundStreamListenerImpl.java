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

import io.grpc.stub.CallStreamObserver;
import java.io.IOException;
import java.util.HashSet;
import java.util.Set;
import org.apache.arrow.flight.grpc.StatusUtils;
import org.apache.arrow.flight.impl.Flight;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.util.Preconditions;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.compression.CompressionCodec;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.ArrowBatchWriter;
import org.apache.arrow.vector.ipc.message.ArrowDictionaryBatch;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.types.pojo.Schema;

/**
 * A base class for writing Arrow data to a Flight stream.
 *
 * <p>Every stream is written by an {@link ArrowBatchWriter}, whose messages go to this listener's
 * {@link StreamOutput}, and {@link #putNext(ArrowBuf)} calls its {@link
 * ArrowBatchWriter#writeBatch()}. There are two kinds of writer, one per way to start a stream:
 *
 * <ul>
 *   <li>{@link #start(VectorSchemaRoot, DictionaryProvider, IpcOption)}: a {@link RootWriter} over
 *       the application's root, which sends the root's contents.
 *   <li>{@link #start(ArrowBatchWriter)}: the application's own writer, which may also send record
 *       batches as they are (e.g. compressed in advance).
 * </ul>
 */
abstract class OutboundStreamListenerImpl implements OutboundStreamListener {
  private final FlightDescriptor descriptor; // nullable
  protected final CallStreamObserver<ArrowMessage> responseObserver;
  // Writes the stream's messages to `output`; null until the stream is started.
  private volatile ArrowBatchWriter writer;
  private final StreamOutput output = new StreamOutput();
  protected boolean tryZeroCopy = ArrowMessage.ENABLE_ZERO_COPY_WRITE;

  OutboundStreamListenerImpl(
      FlightDescriptor descriptor, CallStreamObserver<ArrowMessage> responseObserver) {
    Preconditions.checkNotNull(responseObserver, "responseObserver must be provided");
    this.descriptor = descriptor;
    this.responseObserver = responseObserver;
  }

  @Override
  public boolean isReady() {
    return responseObserver.isReady();
  }

  @Override
  public void setOnReadyHandler(Runnable handler) {
    responseObserver.setOnReadyHandler(handler);
  }

  @Override
  public void start(VectorSchemaRoot root, DictionaryProvider dictionaries, IpcOption option) {
    Preconditions.checkNotNull(root, "root must be provided");
    // Throws if the codec is unavailable, e.g. arrow-compression is not on the classpath, or if
    // the schema has unions and the option V4 metadata, before anything is sent.
    start(new RootWriter(root, dictionaries, option));
  }

  @Override
  public void start(ArrowBatchWriter writer) {
    Preconditions.checkNotNull(writer, "writer must be provided");
    try {
      // Sends the schema, and for a RootWriter the dictionaries. Throws if the writer has already
      // started, or is an ArrowWriter (which writes to a channel), before anything is sent.
      writer.start(output);
    } catch (IOException e) {
      throw CallStatus.INTERNAL
          .withCause(e)
          .withDescription("Could not send the schema: " + e)
          .toRuntimeException();
    }
    this.writer = writer;
  }

  @Override
  public void putNext() {
    putNext(null);
  }

  /**
   * Busy-wait until the stream is ready.
   *
   * <p>This is overridable as client/server have different behavior.
   */
  protected abstract void waitUntilStreamReady();

  @Override
  public void putNext(ArrowBuf metadata) {
    final ArrowBatchWriter writer = this.writer;
    if (writer == null) {
      // As before writers, the metadata is left to the caller.
      throw CallStatus.INTERNAL
          .withDescription("Stream was not started, call start()")
          .toRuntimeException();
    }
    output.writeBatch(writer, metadata);
  }

  @Override
  public void putMetadata(ArrowBuf metadata) {
    waitUntilStreamReady();
    try (final ArrowMessage message = new ArrowMessage(metadata)) {
      responseObserver.onNext(message);
    } catch (Exception e) {
      throw StatusUtils.fromThrowable(e);
    }
  }

  @Override
  public void error(Throwable ex) {
    responseObserver.onError(StatusUtils.toGrpcException(ex));
  }

  @Override
  public void completed() {
    responseObserver.onCompleted();
  }

  @Override
  public void setUseZeroCopy(boolean enabled) {
    tryZeroCopy = enabled;
  }

  /**
   * The writer of a stream started with the application's root: {@link #writeBatch()} sends the
   * root's contents. It is an {@link ArrowBatchWriter} like the application's own, except that it
   * sends every dictionary once, right after the schema, as Flight always has: they are not sent
   * again if they change, so no copies of them are kept, and there is nothing to close.
   */
  private static final class RootWriter extends ArrowBatchWriter {
    private final DictionaryProvider dictionaries;
    private final Set<Long> dictionaryIds = new HashSet<>();

    RootWriter(VectorSchemaRoot root, DictionaryProvider dictionaries, IpcOption option) {
      super(root, dictionaries, option);
      this.dictionaries = dictionaries;
      DictionaryUtils.generateSchema(root.getSchema(), dictionaries, dictionaryIds);
    }

    @Override
    public void start(MessageOutput output) throws IOException {
      super.start(output);
      for (long id : dictionaryIds) {
        writeDictionaryBatch(dictionaries.lookup(id));
      }
    }

    @Override
    protected void ensureDictionariesWritten(DictionaryProvider provider, Set<Long> ids) {
      // Sent by start().
    }
  }

  /**
   * Sends the messages of the stream's writer, whichever kind it is.
   *
   * <p>The root's contents and the dictionaries come uncompressed with the writer's codec, and are
   * compressed as gRPC serializes them (see {@link ArrowMessage#asInputStream()}). A batch the
   * application's writer gives as it is (see {@link ArrowBatchWriter#writeBatch(ArrowRecordBatch)})
   * is sent like the root's contents, with its body unchanged, after checking it.
   */
  private final class StreamOutput implements ArrowBatchWriter.MessageOutput {
    // Schema as sent, in which dictionary-encoded fields have their value type; batches given as
    // they are are checked against it. Null until the writer has started.
    private Schema messageSchema;
    // The metadata of the putNext() in progress, until a record batch takes it.
    private ArrowBuf pendingMetadata;
    private boolean batchWritten;

    /** Have the writer write a batch, taking ownership of the metadata even if this throws. */
    void writeBatch(ArrowBatchWriter writer, ArrowBuf metadata) {
      try {
        waitUntilStreamReady();
        pendingMetadata = metadata;
        batchWritten = false;
        try {
          writer.writeBatch();
        } catch (IOException e) {
          throw CallStatus.INTERNAL
              .withCause(e)
              .withDescription("Could not write the batch: " + e)
              .toRuntimeException();
        }
        if (!batchWritten) {
          throw new IllegalStateException("ArrowBatchWriter#writeBatch() wrote no record batch");
        }
      } finally {
        if (pendingMetadata != null) {
          pendingMetadata.close();
          pendingMetadata = null;
        }
      }
    }

    @Override
    public void writeSchema(Schema schema, IpcOption option) {
      final Flight.FlightDescriptor protoDescriptor =
          descriptor == null ? null : descriptor.toProtocol();
      send(new ArrowMessage(protoDescriptor, schema, option));
      messageSchema = schema;
    }

    @Override
    public void writeDictionaryBatch(
        ArrowDictionaryBatch batch, IpcOption option, CompressionCodec codec) {
      // The message holds its own references to the dictionary's buffers. Without a codec, the
      // body is sent as it is (e.g. a dictionary batch read from an IPC file).
      send(new ArrowMessage(batch, option, codec));
    }

    @Override
    public void writeRecordBatch(ArrowRecordBatch batch, IpcOption option, CompressionCodec codec) {
      Preconditions.checkNotNull(batch, "batch must be provided");
      if (codec == null) {
        // A batch given as it is. Fail here rather than on the peer, far from the bug.
        RecordBatchChecks.check(messageSchema, batch);
      }
      final ArrowBuf metadata = pendingMetadata;
      pendingMetadata = null;
      batchWritten = true;
      // Send the batch with our own references to its buffers, which the message releases (the
      // rebuilt batch itself is not closed, as that would release them twice): the writer closes
      // its batch once this returns. Rebuilding it also lays the buffers out at 8-byte boundaries,
      // as Flight pads them on the wire, whatever the writer's batch says. With a codec, the body
      // is compressed as the message is serialized; without, it is sent as it is.
      send(
          new ArrowMessage(
              new ArrowRecordBatch(
                  batch.getLength(),
                  batch.getNodes(),
                  batch.getBuffers(),
                  batch.getBodyCompression(),
                  batch.getVariadicBufferCounts(),
                  /* alignBuffers */ true,
                  /* retainBuffers */ true),
              metadata,
              tryZeroCopy,
              option,
              codec));
    }

    /**
     * Send a message, and close it: closing is a no-op if gRPC has taken the message's buffers.
     * Otherwise, e.g. if the call is cancelled and gRPC does not write the message, it frees them.
     */
    private void send(ArrowMessage message) {
      try (message) {
        responseObserver.onNext(message);
      } catch (RuntimeException e) {
        throw e;
      } catch (Exception e) {
        // From ArrowMessage#close, which only closes non-throwing things. The application can't
        // do anything about it, but other state (e.g. allocators) may now be inconsistent.
        throw new RuntimeException("Could not free ArrowMessage", e);
      }
    }
  }
}
