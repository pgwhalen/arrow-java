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
import org.apache.arrow.flight.grpc.StatusUtils;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.util.Preconditions;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.VectorUnloader;
import org.apache.arrow.vector.compression.CompressionCodec;
import org.apache.arrow.vector.compression.CompressionUtil;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.message.IpcOption;

/** A base class for writing Arrow data to a Flight stream. */
abstract class OutboundStreamListenerImpl implements OutboundStreamListener {
  private final FlightDescriptor descriptor; // nullable
  protected final CallStreamObserver<ArrowMessage> responseObserver;
  protected final CompressedBodyHolder compressedBodies;
  protected volatile VectorUnloader unloader; // null until stream started
  protected IpcOption option; // null until stream started
  protected boolean tryZeroCopy = ArrowMessage.ENABLE_ZERO_COPY_WRITE;

  OutboundStreamListenerImpl(
      FlightDescriptor descriptor,
      CallStreamObserver<ArrowMessage> responseObserver,
      CompressedBodyHolder compressedBodies) {
    Preconditions.checkNotNull(responseObserver, "responseObserver must be provided");
    Preconditions.checkNotNull(compressedBodies, "compressedBodies must be provided");
    this.compressedBodies = compressedBodies;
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
    this.option = option;
    final CompressionCodec codec = CompressionUtil.createCodec(option);
    try {
      DictionaryUtils.generateSchemaMessages(
          root.getSchema(), descriptor, dictionaries, option, codec, this::send);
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
    // We include the null count and align buffers to be compatible with Flight/C++
    unloader =
        new VectorUnloader(root, /* includeNullCount */ true, codec, /* alignBuffers */ true);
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
    if (unloader == null) {
      throw CallStatus.INTERNAL
          .withDescription("Stream was not started, call start()")
          .toRuntimeException();
    }

    waitUntilStreamReady();
    // close is a no-op if the message has been written to gRPC, otherwise frees the associated
    // buffers
    // in some code paths (e.g. if the call is cancelled), gRPC does not write the message, so we
    // need to clean up
    // ourselves. Normally, writing the ArrowMessage will transfer ownership of the data to
    // gRPC/Netty.
    // Known issue, GH-0000: closing the message here assumes gRPC is done with it once onNext
    // returns, but a client call may serialize it later or again, see ArrowMessage#asInputStream.
    // GH-0000 will have the client keep the message's buffers until gRPC is done with it.
    try (final ArrowMessage message =
        new ArrowMessage(unloader.getRecordBatch(), metadata, tryZeroCopy, option)) {
      send(message);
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

  private void send(ArrowMessage message) {
    message.setCompressedBodyHolder(compressedBodies);
    responseObserver.onNext(message);
    sent(message);
  }

  /**
   * Called after a message is handed to gRPC, before it is closed.
   *
   * <p>Overridden by clients, where gRPC may serialize the message later (see {@link
   * CompressedBodyHolder}).
   */
  protected void sent(ArrowMessage message) {}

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
    try {
      responseObserver.onError(StatusUtils.toGrpcException(ex));
    } finally {
      // The caller may close its allocator as soon as this returns.
      compressedBodies.writerDone();
    }
  }

  @Override
  public void completed() {
    try {
      responseObserver.onCompleted();
    } finally {
      // The caller may close its allocator as soon as this returns.
      compressedBodies.writerDone();
    }
  }

  @Override
  public void setUseZeroCopy(boolean enabled) {
    tryZeroCopy = enabled;
  }
}
