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
import java.util.concurrent.atomic.AtomicLong;
import org.apache.arrow.flight.grpc.StatusUtils;
import org.apache.arrow.flight.impl.Flight;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.util.Preconditions;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.VectorUnloader;
import org.apache.arrow.vector.compression.CompressionCodec;
import org.apache.arrow.vector.compression.CompressionUtil;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.ArrowWriter;
import org.apache.arrow.vector.ipc.message.ArrowDictionaryBatch;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.types.pojo.Schema;

/** A base class for writing Arrow data to a Flight stream. */
abstract class OutboundStreamListenerImpl implements OutboundStreamListener {
  private final FlightDescriptor descriptor; // nullable
  protected final CallStreamObserver<ArrowMessage> responseObserver;
  protected volatile VectorUnloader unloader; // null until started with a root
  protected IpcOption option; // null until stream started
  // Compresses the root's record batches as they are serialized; null until started with a root.
  private CompressionCodec codec;
  // Null until started with a writer.
  private volatile ArrowWriter writer;
  private final WriterOutput writerOutput = new WriterOutput();
  protected boolean tryZeroCopy = ArrowMessage.ENABLE_ZERO_COPY_WRITE;

  OutboundStreamListenerImpl(
      FlightDescriptor descriptor, CallStreamObserver<ArrowMessage> responseObserver) {
    Preconditions.checkNotNull(responseObserver, "responseObserver must be provided");
    this.descriptor = descriptor;
    this.responseObserver = responseObserver;
    this.unloader = null;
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
    this.option = option;
    // Throws if the codec is unavailable, e.g. arrow-compression is not on the classpath, before
    // anything is sent.
    final CompressionCodec codec = CompressionUtil.createCodec(option);
    try {
      DictionaryUtils.generateSchemaMessages(
          root.getSchema(), descriptor, dictionaries, option, codec, responseObserver::onNext);
    } catch (RuntimeException e) {
      // Propagate runtime exceptions, like those raised when trying to write unions with V4
      // metadata
      throw e;
    } catch (Exception e) {
      // Only happens if closing buffers somehow fails - indicates application is an unknown state
      // so propagate
      // the exception
      throw new RuntimeException("Could not generate and send all schema messages", e);
    }
    this.codec = codec;
    unloader = DictionaryUtils.newUnloader(root);
  }

  @Override
  public void start(ArrowWriter writer) {
    Preconditions.checkNotNull(writer, "writer must be provided");
    try {
      // Sends the schema; dictionaries are sent by the writer with its first batch. Throws if the
      // writer has a channel or has already started, before anything is sent.
      writer.start(writerOutput);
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
    final ArrowWriter writer = this.writer;
    if (writer != null) {
      writerOutput.writeBatch(writer, metadata);
      return;
    }
    if (unloader == null) {
      throw CallStatus.INTERNAL
          .withDescription("Stream was not started, call start()")
          .toRuntimeException();
    }
    waitUntilStreamReady();
    send(unloader.getRecordBatch(), metadata, option, codec);
  }

  /**
   * Send a record batch, taking ownership of its buffers and of the metadata.
   *
   * @param codec Compresses the body as it is sent, or null to send it as it is.
   */
  private void send(
      ArrowRecordBatch batch, ArrowBuf metadata, IpcOption option, CompressionCodec codec) {
    send(/* bytesWritten */ null, batch, metadata, option, codec);
  }

  /**
   * As {@link #send(ArrowRecordBatch, ArrowBuf, IpcOption, CompressionCodec)}, counting the bytes
   * of the message in {@code bytesWritten} (if not null) once gRPC serializes it.
   */
  private void send(
      AtomicLong bytesWritten,
      ArrowRecordBatch batch,
      ArrowBuf metadata,
      IpcOption option,
      CompressionCodec codec) {
    // close is a no-op if the message has been written to gRPC, otherwise frees the associated
    // buffers
    // in some code paths (e.g. if the call is cancelled), gRPC does not write the message, so we
    // need to clean up
    // ourselves. Normally, writing the ArrowMessage will transfer ownership of the data to
    // gRPC/Netty.
    try (final ArrowMessage message =
        new ArrowMessage(batch, metadata, tryZeroCopy, option, codec)
            .countSerializedBytes(bytesWritten)) {
      responseObserver.onNext(message);
    } catch (Exception e) {
      // This exception comes from ArrowMessage#close, not responseObserver#onNext.
      // Generally this should not happen - ArrowMessage's implementation only closes non-throwing
      // things.
      // The user can't reasonably do anything about this, but if something does throw, we shouldn't
      // let
      // execution continue since other state (e.g. allocators) may be in an odd state.
      throw new RuntimeException("Could not free ArrowMessage", e);
    }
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
   * Receives the messages of a writer given to {@link #start(ArrowWriter)}.
   *
   * <p>They are sent exactly as the messages of a stream started with a root: the root's contents
   * and the dictionaries come uncompressed with the writer's codec, and are compressed as gRPC
   * serializes them (see {@link ArrowMessage#asInputStream()}). A batch the writer gives as it is
   * (see {@link ArrowWriter#writeBatch(ArrowRecordBatch)}) is sent like the root's contents, with
   * its body unchanged.
   */
  private final class WriterOutput implements ArrowWriter.MessageOutput {
    // Schema as sent, in which dictionary-encoded fields have their value type; batches given as
    // they are are checked against it. Null until the writer has started.
    private Schema messageSchema;
    // The metadata of the putNext() in progress, until a record batch takes it.
    private ArrowBuf pendingMetadata;
    private boolean batchWritten;
    // The bytes of the Flight messages serialized so far, which gRPC may do on another thread.
    private final AtomicLong bytesWritten = new AtomicLong();

    /** Have the writer write a batch, taking ownership of the metadata even if this throws. */
    void writeBatch(ArrowWriter writer, ArrowBuf metadata) {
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
          throw new IllegalStateException("ArrowWriter#writeBatch() wrote no record batch");
        }
      } finally {
        if (pendingMetadata != null) {
          pendingMetadata.close();
          pendingMetadata = null;
        }
      }
    }

    @Override
    public long bytesWritten() {
      return bytesWritten.get();
    }

    private void sendAndClose(ArrowMessage message) {
      try (ArrowMessage counted = message.countSerializedBytes(bytesWritten)) {
        responseObserver.onNext(counted);
      } catch (RuntimeException e) {
        throw e;
      } catch (Exception e) {
        // From ArrowMessage#close, which only closes non-throwing things.
        throw new RuntimeException("Could not free ArrowMessage", e);
      }
    }

    @Override
    public void writeSchema(Schema schema, IpcOption option) {
      final Flight.FlightDescriptor protoDescriptor =
          descriptor == null ? null : descriptor.toProtocol();
      sendAndClose(new ArrowMessage(protoDescriptor, schema, option));
      messageSchema = schema;
    }

    @Override
    public void writeDictionaryBatch(
        ArrowDictionaryBatch batch, IpcOption option, CompressionCodec codec) {
      // The message holds its own references to the dictionary's buffers.
      sendAndClose(new ArrowMessage(batch, option, codec));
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
      // as Flight pads them on the wire, whatever the writer's batch says.
      send(
          bytesWritten,
          new ArrowRecordBatch(
              batch.getLength(),
              batch.getNodes(),
              batch.getBuffers(),
              batch.getBodyCompression(),
              batch.getVariadicBufferCounts(),
              /* alignBuffers */ true,
              /* retainBuffers */ true),
          metadata,
          option,
          codec);
    }
  }
}
