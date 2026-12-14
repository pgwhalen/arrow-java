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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.google.protobuf.ByteString;
import com.google.protobuf.CodedInputStream;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.WireFormat;
import io.grpc.Drainable;
import io.grpc.KnownLength;
import io.grpc.MethodDescriptor.Marshaller;
import io.grpc.protobuf.ProtoUtils;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufInputStream;
import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.function.Function;
import java.util.function.Supplier;
import org.apache.arrow.flight.grpc.AddWritableBuffer;
import org.apache.arrow.flight.grpc.GetReadableBuffer;
import org.apache.arrow.flight.impl.Flight.FlightData;
import org.apache.arrow.flight.impl.Flight.FlightDescriptor;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.util.AutoCloseables;
import org.apache.arrow.util.Preconditions;
import org.apache.arrow.vector.compression.CompressionCodec;
import org.apache.arrow.vector.compression.CompressionUtil;
import org.apache.arrow.vector.ipc.message.ArrowDictionaryBatch;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.ipc.message.MessageMetadataResult;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.MetadataVersion;
import org.apache.arrow.vector.types.pojo.Schema;

/** The in-memory representation of FlightData used to manage a stream of Arrow messages. */
class ArrowMessage implements AutoCloseable {

  // If true, deserialize Arrow data by giving Arrow a reference to the underlying gRPC buffer
  // instead of copying the data. Defaults to true.
  public static final boolean ENABLE_ZERO_COPY_READ;
  // If true, serialize Arrow data by giving gRPC a reference to the underlying Arrow buffer
  // instead of copying the data. Defaults to false.
  public static final boolean ENABLE_ZERO_COPY_WRITE;

  static {
    String zeroCopyReadFlag = System.getProperty("arrow.flight.enable_zero_copy_read");
    if (zeroCopyReadFlag == null) {
      zeroCopyReadFlag = System.getenv("ARROW_FLIGHT_ENABLE_ZERO_COPY_READ");
    }
    String zeroCopyWriteFlag = System.getProperty("arrow.flight.enable_zero_copy_write");
    if (zeroCopyWriteFlag == null) {
      zeroCopyWriteFlag = System.getenv("ARROW_FLIGHT_ENABLE_ZERO_COPY_WRITE");
    }
    ENABLE_ZERO_COPY_READ = !"false".equalsIgnoreCase(zeroCopyReadFlag);
    ENABLE_ZERO_COPY_WRITE = "true".equalsIgnoreCase(zeroCopyWriteFlag);
  }

  private static final int DESCRIPTOR_TAG =
      (FlightData.FLIGHT_DESCRIPTOR_FIELD_NUMBER << 3) | WireFormat.WIRETYPE_LENGTH_DELIMITED;
  private static final int BODY_TAG =
      (FlightData.DATA_BODY_FIELD_NUMBER << 3) | WireFormat.WIRETYPE_LENGTH_DELIMITED;
  private static final int HEADER_TAG =
      (FlightData.DATA_HEADER_FIELD_NUMBER << 3) | WireFormat.WIRETYPE_LENGTH_DELIMITED;
  private static final int APP_METADATA_TAG =
      (FlightData.APP_METADATA_FIELD_NUMBER << 3) | WireFormat.WIRETYPE_LENGTH_DELIMITED;

  private static final Marshaller<FlightData> NO_BODY_MARSHALLER =
      ProtoUtils.marshaller(FlightData.getDefaultInstance());

  /**
   * Get the application-specific metadata in this message. The ArrowMessage retains ownership of
   * the buffer.
   */
  public ArrowBuf getApplicationMetadata() {
    return appMetadata;
  }

  /** Types of messages that can be sent. */
  public enum HeaderType {
    NONE,
    SCHEMA,
    DICTIONARY_BATCH,
    RECORD_BATCH,
    TENSOR;

    public static HeaderType getHeader(byte b) {
      switch (b) {
        case 0:
          return NONE;
        case 1:
          return SCHEMA;
        case 2:
          return DICTIONARY_BATCH;
        case 3:
          return RECORD_BATCH;
        case 4:
          return TENSOR;
        default:
          throw new UnsupportedOperationException("unknown type: " + b);
      }
    }
  }

  // Pre-allocated buffers for padding serialized ArrowMessages.
  private static final List<ByteBuf> PADDING_BUFFERS =
      Arrays.asList(
          null,
          Unpooled.copiedBuffer(new byte[] {0}),
          Unpooled.copiedBuffer(new byte[] {0, 0}),
          Unpooled.copiedBuffer(new byte[] {0, 0, 0}),
          Unpooled.copiedBuffer(new byte[] {0, 0, 0, 0}),
          Unpooled.copiedBuffer(new byte[] {0, 0, 0, 0, 0}),
          Unpooled.copiedBuffer(new byte[] {0, 0, 0, 0, 0, 0}),
          Unpooled.copiedBuffer(new byte[] {0, 0, 0, 0, 0, 0, 0}));

  private final IpcOption writeOption;
  private final FlightDescriptor descriptor;
  private final MessageMetadataResult message;
  private final ArrowBuf appMetadata;
  private final List<ArrowBuf> bufs;
  // Compresses the body each time the message is serialized; null if the body is sent as it is.
  // The message itself only ever holds the uncompressed body (bufs), exactly as without
  // compression: see asInputStream.
  private final CompressionCodec codec;
  // Serializes the IPC header (FlightData.data_header, like `message`) to send with a given
  // compressed body; null unless codec is set. The header records the offset and length of every
  // body buffer, which are only known once the body has been compressed, so unlike `message` it
  // cannot be serialized up front.
  private final Function<List<ArrowBuf>, ByteBuffer> headerForCompressedBody;
  private final boolean tryZeroCopyWrite;

  public ArrowMessage(FlightDescriptor descriptor, Schema schema, IpcOption option) {
    this.writeOption = option;
    ByteBuffer serializedMessage = MessageSerializer.serializeMetadata(schema, writeOption);
    this.message =
        MessageMetadataResult.create(serializedMessage.slice(), serializedMessage.remaining());
    bufs = ImmutableList.of();
    this.descriptor = descriptor;
    this.appMetadata = null;
    this.codec = null;
    this.headerForCompressedBody = null;
    this.tryZeroCopyWrite = false;
  }

  /**
   * Create an ArrowMessage from a record batch and app metadata.
   *
   * @param batch The record batch.
   * @param appMetadata The app metadata. May be null. Takes ownership of the buffer otherwise.
   * @param tryZeroCopy Whether to enable the zero-copy optimization.
   */
  public ArrowMessage(
      ArrowRecordBatch batch, ArrowBuf appMetadata, boolean tryZeroCopy, IpcOption option) {
    this(batch, appMetadata, tryZeroCopy, option, /* codec */ null);
  }

  /**
   * As {@link #ArrowMessage(ArrowRecordBatch, ArrowBuf, boolean, IpcOption)}, compressing the body
   * with the given codec as the message is serialized.
   *
   * @param batch The batch, uncompressed if a codec is given; otherwise it is sent as it is.
   * @param codec The codec, or null (or {@link CompressionCodec} for {@code NO_COMPRESSION}) to
   *     send the body as it is.
   */
  ArrowMessage(
      ArrowRecordBatch batch,
      ArrowBuf appMetadata,
      boolean tryZeroCopy,
      IpcOption option,
      CompressionCodec codec) {
    this.writeOption = option;
    // The header for the body as given. With a codec, this is only used for the message type: the
    // header that is sent is serialized again for the compressed body, by headerForCompressedBody.
    ByteBuffer serializedMessage = MessageSerializer.serializeMetadata(batch, writeOption);
    this.message =
        MessageMetadataResult.create(serializedMessage.slice(), serializedMessage.remaining());
    this.bufs = ImmutableList.copyOf(batch.getBuffers());
    this.codec = compresses(codec) ? codec : null;
    this.headerForCompressedBody =
        this.codec == null
            ? null
            : compressed ->
                MessageSerializer.serializeMetadata(compressedBatch(batch, compressed), option);
    this.descriptor = null;
    this.appMetadata = appMetadata;
    this.tryZeroCopyWrite = tryZeroCopy;
  }

  public ArrowMessage(ArrowDictionaryBatch batch, IpcOption option) {
    this(batch, option, /* codec */ null);
  }

  /**
   * As {@link #ArrowMessage(ArrowDictionaryBatch, IpcOption)}, compressing the body with the given
   * codec as the message is serialized.
   */
  ArrowMessage(ArrowDictionaryBatch batch, IpcOption option, CompressionCodec codec) {
    this.writeOption = option;
    // As for a record batch, the header for the body as given: see headerForCompressedBody.
    ByteBuffer serializedMessage = MessageSerializer.serializeMetadata(batch, writeOption);
    serializedMessage = serializedMessage.slice();
    this.message = MessageMetadataResult.create(serializedMessage, serializedMessage.remaining());
    // asInputStream will free the buffers implicitly, so increment the reference count
    batch.getDictionary().getBuffers().forEach(buf -> buf.getReferenceManager().retain());
    this.bufs = ImmutableList.copyOf(batch.getDictionary().getBuffers());
    this.descriptor = null;
    this.appMetadata = null;
    this.codec = compresses(codec) ? codec : null;
    final long id = batch.getDictionaryId();
    final boolean isDelta = batch.isDelta();
    final ArrowRecordBatch dictionary = batch.getDictionary();
    this.headerForCompressedBody =
        this.codec == null
            ? null
            : compressed ->
                MessageSerializer.serializeMetadata(
                    new ArrowDictionaryBatch(id, compressedBatch(dictionary, compressed), isDelta),
                    option);
    this.tryZeroCopyWrite = false;
  }

  /**
   * Create an ArrowMessage containing only application metadata.
   *
   * @param appMetadata The application-provided metadata buffer.
   */
  public ArrowMessage(ArrowBuf appMetadata) {
    // No need to take IpcOption as it's not used to serialize this kind of message.
    this.writeOption = IpcOption.DEFAULT;
    this.message = null;
    this.bufs = ImmutableList.of();
    this.descriptor = null;
    this.appMetadata = appMetadata;
    this.codec = null;
    this.headerForCompressedBody = null;
    this.tryZeroCopyWrite = false;
  }

  public ArrowMessage(FlightDescriptor descriptor) {
    // No need to take IpcOption as it's not used to serialize this kind of message.
    this.writeOption = IpcOption.DEFAULT;
    this.message = null;
    this.bufs = ImmutableList.of();
    this.descriptor = descriptor;
    this.appMetadata = null;
    this.codec = null;
    this.headerForCompressedBody = null;
    this.tryZeroCopyWrite = false;
  }

  private ArrowMessage(
      FlightDescriptor descriptor,
      MessageMetadataResult message,
      ArrowBuf appMetadata,
      ArrowBuf buf) {
    // No need to take IpcOption as this is used for deserialized ArrowMessage coming from the wire.
    this.writeOption =
        message != null
            ?
            // avoid writing legacy ipc format by default
            new IpcOption(false, MetadataVersion.fromFlatbufID(message.getMessage().version()))
            : IpcOption.DEFAULT;
    this.message = message;
    this.descriptor = descriptor;
    this.appMetadata = appMetadata;
    this.bufs = buf == null ? ImmutableList.of() : ImmutableList.of(buf);
    this.codec = null;
    this.headerForCompressedBody = null;
    this.tryZeroCopyWrite = false;
  }

  private static boolean compresses(CompressionCodec codec) {
    return codec != null && codec.getCodecType() != CompressionUtil.CodecType.NO_COMPRESSION;
  }

  /**
   * The header-only batch of a compressed body: the batch's layout, with the compressed buffers. It
   * holds no references, and must not be closed.
   */
  private ArrowRecordBatch compressedBatch(ArrowRecordBatch batch, List<ArrowBuf> compressed) {
    return new ArrowRecordBatch(
        batch.getLength(),
        batch.getNodes(),
        compressed,
        CompressionUtil.createBodyCompression(codec),
        batch.getVariadicBufferCounts(),
        /* alignBuffers */ true,
        /* retainBuffers */ false);
  }

  public MessageMetadataResult asSchemaMessage() {
    return message;
  }

  public FlightDescriptor getDescriptor() {
    return descriptor;
  }

  public HeaderType getMessageType() {
    if (message == null) {
      // Null message occurs for metadata-only messages (in DoExchange)
      return HeaderType.NONE;
    }
    return HeaderType.getHeader(message.headerType());
  }

  public Schema asSchema() {
    Preconditions.checkArgument(bufs.size() == 0);
    Preconditions.checkArgument(getMessageType() == HeaderType.SCHEMA);
    return MessageSerializer.deserializeSchema(message);
  }

  public ArrowRecordBatch asRecordBatch() throws IOException {
    Preconditions.checkArgument(
        bufs.size() == 1, "A batch can only be consumed if it contains a single ArrowBuf.");
    Preconditions.checkArgument(getMessageType() == HeaderType.RECORD_BATCH);

    ArrowBuf underlying = bufs.get(0);

    underlying.getReferenceManager().retain();
    return MessageSerializer.deserializeRecordBatch(message, underlying);
  }

  public ArrowDictionaryBatch asDictionaryBatch() throws IOException {
    Preconditions.checkArgument(
        bufs.size() == 1, "A batch can only be consumed if it contains a single ArrowBuf.");
    Preconditions.checkArgument(getMessageType() == HeaderType.DICTIONARY_BATCH);
    ArrowBuf underlying = bufs.get(0);
    // Retain a reference to keep the batch alive when the message is closed
    underlying.getReferenceManager().retain();
    // Do not set drained - we still want to release our reference
    return MessageSerializer.deserializeDictionaryBatch(message, underlying);
  }

  public Iterable<ArrowBuf> getBufs() {
    return Iterables.unmodifiableIterable(bufs);
  }

  private static ArrowMessage frame(BufferAllocator allocator, final InputStream stream) {

    ArrowBuf body = null;
    ArrowBuf appMetadata = null;
    try {
      FlightDescriptor descriptor = null;
      MessageMetadataResult header = null;
      while (stream.available() > 0) {
        final int tagFirstByte = stream.read();
        if (tagFirstByte == -1) {
          break;
        }
        int tag = readRawVarint32(tagFirstByte, stream);
        switch (tag) {
          case DESCRIPTOR_TAG:
            {
              byte[] bytes = readFieldBytes(stream);
              descriptor = FlightDescriptor.parseFrom(bytes);
              break;
            }
          case HEADER_TAG:
            {
              byte[] bytes = readFieldBytes(stream);
              header = MessageMetadataResult.create(ByteBuffer.wrap(bytes), bytes.length);
              break;
            }
          case APP_METADATA_TAG:
            {
              if (appMetadata != null) {
                // only read last app metadata.
                appMetadata.close();
                appMetadata = null;
              }
              appMetadata = readFieldBuffer(allocator, stream);
              break;
            }
          case BODY_TAG:
            if (body != null) {
              // only read last body.
              body.getReferenceManager().release();
              body = null;
            }
            body = readFieldBuffer(allocator, stream);
            break;

          default:
            // ignore unknown fields.
        }
      }
      // Protobuf implementations can omit empty fields, such as body; for some message types, like
      // RecordBatch,
      // this will fail later as we still expect an empty buffer. In those cases only, fill in an
      // empty buffer here -
      // in other cases, like Schema, having an unexpected empty buffer will also cause failures.
      // We don't fill in defaults for fields like header, for which there is no reasonable default,
      // or for appMetadata
      // or descriptor, which are intended to be empty in some cases.
      if (header != null) {
        switch (HeaderType.getHeader(header.headerType())) {
          case SCHEMA:
            // Ignore 0-length buffers in case a Protobuf implementation wrote it out
            if (body != null && body.capacity() == 0) {
              body.close();
              body = null;
            }
            break;
          case DICTIONARY_BATCH:
          case RECORD_BATCH:
            // A Protobuf implementation can skip 0-length bodies, so ensure we fill it in here
            if (body == null) {
              body = allocator.getEmpty();
            }
            break;
          case NONE:
          case TENSOR:
          default:
            // Do nothing
            break;
        }
      }
      return new ArrowMessage(descriptor, header, appMetadata, body);
    } catch (Exception ioe) {
      // No ArrowMessage takes ownership of the buffers read so far, so release them here.
      AutoCloseables.close(ioe, appMetadata, body);
      throw new RuntimeException(ioe);
    }
  }

  private static int readRawVarint32(InputStream is) throws IOException {
    int firstByte = is.read();
    return readRawVarint32(firstByte, is);
  }

  private static int readRawVarint32(int firstByte, InputStream is) throws IOException {
    return CodedInputStream.readRawVarint32(firstByte, is);
  }

  /**
   * Read and validate the length prefix of a length-delimited field.
   *
   * <p>The length is read straight off the wire, so it must not size an allocation unchecked. It
   * can only be compared to the bytes left in the message when the stream is {@link KnownLength}:
   * {@code available()} means something else on other streams (the decompressing stream gRPC uses
   * for compressed messages reports 1 until EOF), so for those the read itself bounds the
   * allocation, see {@link #readFieldBytes}.
   */
  private static int readFieldLength(InputStream stream) throws IOException {
    final int size = readRawVarint32(stream);
    if (size < 0) {
      throw new IOException("Malformed FlightData frame: negative field length " + size);
    }
    if (stream instanceof KnownLength && size > stream.available()) {
      throw fieldTooLong(size, stream.available());
    }
    return size;
  }

  /**
   * Read a length-delimited field into a byte array.
   *
   * <p>{@link InputStream#readNBytes(int)} grows the array as bytes arrive, so a length prefix
   * larger than the message is rejected without allocating the declared length first.
   */
  private static byte[] readFieldBytes(InputStream stream) throws IOException {
    final int size = readFieldLength(stream);
    final byte[] bytes = stream.readNBytes(size);
    if (bytes.length != size) {
      throw fieldTooLong(size, bytes.length);
    }
    return bytes;
  }

  /** Read a length-delimited field into a new buffer. The caller must release the buffer. */
  private static ArrowBuf readFieldBuffer(BufferAllocator allocator, InputStream stream)
      throws IOException {
    if (!(stream instanceof KnownLength)) {
      // The length can't be checked up front, so only allocate once the bytes have arrived.
      final byte[] bytes = readFieldBytes(stream);
      final ArrowBuf buf = allocator.buffer(bytes.length);
      buf.writeBytes(bytes);
      return buf;
    }
    final int size = readFieldLength(stream);
    final ArrowBuf buf = allocator.buffer(size);
    try {
      GetReadableBuffer.readIntoBuffer(stream, buf, size, ENABLE_ZERO_COPY_READ);
    } catch (IOException | RuntimeException e) {
      buf.close();
      throw e;
    }
    return buf;
  }

  private static IOException fieldTooLong(int size, int remaining) {
    return new IOException(
        "Malformed FlightData frame: field length "
            + size
            + " exceeds "
            + remaining
            + " bytes remaining in the message");
  }

  /**
   * Convert the ArrowMessage to an InputStream.
   *
   * <p>Implicitly, this transfers ownership of the contained buffers to the InputStream.
   *
   * <p><b>Known issue, GH-0000.</b> gRPC's marshaller contract treats a message as an immutable
   * value: gRPC may call this after {@code onNext} has returned (while a client call connects),
   * more than once (when a client call is retried, all messages sent so far are replayed), and may
   * read the stream later (the in-process transport). This class does not meet that contract,
   * whether or not the body is compressed:
   *
   * <ol>
   *   <li>A body written without zero-copy is referenced without taking a reference, so a stream
   *       read after the writer has refilled its root silently returns (or compresses) whatever is
   *       there by then. Zero-copy streams do hold references, so they leak the body if gRPC drops
   *       them without closing them.
   *   <li>Serializing an uncompressed batch consumes the header buffer, so serializing it again
   *       sends an empty IPC header. (A compressed batch's header is built anew each time.)
   *   <li>The writer closes the message right after {@code onNext}, and refills its root, so when
   *       the message is serialized again its body may have been freed. That throws on gRPC's
   *       executor, which only logs it, and the call hangs.
   * </ol>
   *
   * <p>GH-0000 will make the message an owned, repeatable value, so that its lifetime follows gRPC
   * rather than the writer: serializing will copy the header from a duplicate; every stream will
   * hold references to its body, as zero-copy streams do now; clients will keep each message's
   * buffers until the call commits or ends; and a failure to serialize will cancel the call with
   * that error instead of hanging it.
   *
   * @param allocator Flight's own allocator, for compressed bodies.
   * @return InputStream
   */
  private InputStream asInputStream(BufferAllocator allocator) {
    if (message == null) {
      // If we have no IPC message, it's a pure-metadata message
      final FlightData.Builder builder = FlightData.newBuilder();
      if (descriptor != null) {
        builder.setFlightDescriptor(descriptor);
      }
      if (appMetadata != null) {
        builder.setAppMetadata(ByteString.copyFrom(appMetadata.nioBuffer()));
      }
      return NO_BODY_MARSHALLER.stream(builder.build());
    }

    if (getMessageType() == HeaderType.SCHEMA) {
      final ByteString bytes =
          ByteString.copyFrom(message.getMessageBuffer(), message.bytesAfterMessage());

      final FlightData.Builder builder = FlightData.newBuilder().setDataHeader(bytes);

      if (descriptor != null) {
        builder.setFlightDescriptor(descriptor);
      }

      Preconditions.checkArgument(bufs.isEmpty());
      return NO_BODY_MARSHALLER.stream(builder.build());
    }

    Preconditions.checkArgument(
        getMessageType() == HeaderType.RECORD_BATCH
            || getMessageType() == HeaderType.DICTIONARY_BATCH);
    // There may be no buffers in the case that we write only a null array
    Preconditions.checkArgument(
        descriptor == null, "Descriptor should only be included in the schema message.");

    final ByteBuffer metadata =
        appMetadata != null && appMetadata.capacity() > 0 ? appMetadata.nioBuffer() : null;
    if (codec == null) {
      return batchStream(message, bufs, metadata, /* retainBody */ tryZeroCopyWrite);
    }

    // The body is compressed when gRPC first reads or drains the stream, rather than now, into
    // Flight's own allocator: gRPC can drop a stream without closing it (a call that fails before
    // it connects, or an in-process call once it is cancelled), and a stream that has not been read
    // yet holds no compressed memory to leak. On the Netty transport, which drains a stream as
    // soon as it is written, that is still within onNext. Until then the stream refers to the
    // uncompressed body exactly as an uncompressed stream does, with references only for
    // zero-copy. The app metadata is copied, as the message frees it once it is sent.
    final ByteBuffer metadataCopy = metadata == null ? null : copy(metadata);
    final List<ArrowBuf> retained = tryZeroCopyWrite ? bufs : ImmutableList.of();
    retained.forEach(buf -> buf.getReferenceManager().retain());
    final Runnable releaseRetained =
        () -> retained.forEach(buf -> buf.getReferenceManager().release());
    return new DeferredInputStream(
        () -> {
          final List<ArrowBuf> compressed = new ArrayList<>(bufs.size());
          try {
            for (ArrowBuf buf : bufs) {
              // The codec closes its input.
              buf.getReferenceManager().retain();
              compressed.add(codec.compress(allocator, buf));
            }
            final ByteBuffer header = headerForCompressedBody.apply(compressed);
            // The stream takes its own references to the compressed buffers, and releases them
            // when gRPC closes it.
            return batchStream(
                MessageMetadataResult.create(header.slice(), header.remaining()),
                compressed,
                metadataCopy,
                /* retainBody */ true);
          } finally {
            compressed.forEach(ArrowBuf::close);
            releaseRetained.run();
          }
        },
        /* onUnread */ releaseRetained);
  }

  private static ByteBuffer copy(ByteBuffer source) {
    final byte[] bytes = new byte[source.remaining()];
    source.duplicate().get(bytes);
    return ByteBuffer.wrap(bytes);
  }

  /**
   * Serialize a record or dictionary batch with the given IPC header and body.
   *
   * @param retainBody Whether the stream holds references to the body until gRPC closes it, as with
   *     zero-copy or for a compressed body, which only the stream refers to. Known issue, GH-0000:
   *     a zero-copy stream leaks the body if gRPC drops it without closing it.
   */
  private InputStream batchStream(
      MessageMetadataResult header,
      List<ArrowBuf> body,
      ByteBuffer appMetadataBytes,
      boolean retainBody) {
    try {
      final ByteString bytes =
          ByteString.copyFrom(header.getMessageBuffer(), header.bytesAfterMessage());

      ByteArrayOutputStream baos = new ByteArrayOutputStream();
      CodedOutputStream cos = CodedOutputStream.newInstance(baos);
      cos.writeBytes(FlightData.DATA_HEADER_FIELD_NUMBER, bytes);

      if (appMetadataBytes != null) {
        // Must call slice() as CodedOutputStream#writeByteBuffer writes -capacity- bytes, not
        // -limit- bytes
        cos.writeByteBuffer(FlightData.APP_METADATA_FIELD_NUMBER, appMetadataBytes.slice());
      }

      cos.writeTag(FlightData.DATA_BODY_FIELD_NUMBER, WireFormat.WIRETYPE_LENGTH_DELIMITED);
      int size = 0;
      List<ByteBuf> allBufs = new ArrayList<>();
      for (ArrowBuf b : body) {
        // [ARROW-11066] This creates a Netty buffer whose refcnt is INDEPENDENT of the backing
        // Arrow buffer. This is susceptible to use-after-free, so we subclass CompositeByteBuf
        // below to tie the Arrow buffer refcnt to the Netty buffer refcnt
        allBufs.add(Unpooled.wrappedBuffer(b.nioBuffer()).retain());
        size += (int) b.readableBytes();
        // [ARROW-4213] These buffers must be aligned to an 8-byte boundary in order to be readable
        // from C++.
        if (b.readableBytes() % 8 != 0) {
          int paddingBytes = (int) (8 - (b.readableBytes() % 8));
          assert paddingBytes > 0 && paddingBytes < 8;
          size += paddingBytes;
          allBufs.add(PADDING_BUFFERS.get(paddingBytes).retain());
        }
      }
      // rawvarint is used for length definition.
      cos.writeUInt32NoTag(size);
      cos.flush();

      ByteBuf initialBuf = Unpooled.buffer(baos.size());
      initialBuf.writeBytes(baos.toByteArray());
      final CompositeByteBuf bb;
      final ImmutableList<ByteBuf> byteBufs =
          ImmutableList.<ByteBuf>builder().add(initialBuf).addAll(allBufs).build();
      // See: https://github.com/apache/arrow/issues/40039
      // CompositeByteBuf requires us to pass maxNumComponents to constructor.
      // This number will be used to decide when to stop adding new components as separate buffers
      // and instead merge existing components into a new buffer by performing a memory copy.
      // We want to avoind memory copies as much as possible so we want to set the limit that won't
      // be reached.
      // At a first glance it seems reasonable to set limit to byteBufs.size() + 1,
      // because it will be enough to avoid merges of byteBufs that we pass to constructor.
      // But later this buffer will be written to socket by Netty
      // and DefaultHttp2ConnectionEncoder uses CoalescingBufferQueue to combine small buffers into
      // one.
      // Method CoalescingBufferQueue.compose will check if current buffer is already a
      // CompositeByteBuf
      // and if it's the case it will just add a new component to this buffer.
      // But in out case if we set maxNumComponents=byteBufs.size() + 1 it will happen on the first
      // attempt
      // to write data to socket because header message is small and Netty will always try to
      // compine it with the
      // large CompositeByteBuf we're creating here.
      // We never want additional memory copies so setting the limit to Integer.MAX_VALUE
      final int maxNumComponents = Integer.MAX_VALUE;
      if (retainBody) {
        bb = new ArrowBufRetainingCompositeByteBuf(maxNumComponents, byteBufs, body);
      } else {
        // Don't retain the buffers in the non-zero-copy path since we're copying them
        // Known issue, GH-0000: gRPC does not always copy them before the writer frees them, see
        // asInputStream(). GH-0000 will retain them here too.
        bb =
            new CompositeByteBuf(
                UnpooledByteBufAllocator.DEFAULT, /* direct */ true, maxNumComponents, byteBufs);
      }
      return new DrainableByteBufInputStream(bb, tryZeroCopyWrite);
    } catch (Exception ex) {
      throw new RuntimeException("Unexpected IO Exception", ex);
    }
  }

  /**
   * A stream that is only created when it is first read or drained. If it is closed unread, {@code
   * onUnread} runs instead.
   */
  private static final class DeferredInputStream extends InputStream implements Drainable {
    private Supplier<InputStream> open;
    private Runnable onUnread;
    private InputStream stream;
    private boolean closed;

    DeferredInputStream(Supplier<InputStream> open, Runnable onUnread) {
      this.open = open;
      this.onUnread = onUnread;
    }

    private synchronized InputStream stream() throws IOException {
      if (closed) {
        throw new IOException("Stream is closed");
      }
      if (stream == null) {
        if (open == null) {
          throw new IOException("Stream could not be created");
        }
        final Supplier<InputStream> opening = open;
        // Even if opening fails, it has run instead of onUnread.
        open = null;
        onUnread = null;
        stream = opening.get();
      }
      return stream;
    }

    @Override
    public int drainTo(OutputStream target) throws IOException {
      return ((Drainable) stream()).drainTo(target);
    }

    @Override
    public int read() throws IOException {
      return stream().read();
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
      return stream().read(b, off, len);
    }

    @Override
    public long skip(long n) throws IOException {
      return stream().skip(n);
    }

    @Override
    public int available() throws IOException {
      return stream().available();
    }

    @Override
    public synchronized void close() throws IOException {
      if (closed) {
        return;
      }
      closed = true;
      if (stream != null) {
        stream.close();
      } else if (onUnread != null) {
        onUnread.run();
      }
    }
  }

  /**
   * ARROW-11066: enable the zero-copy optimization and protect against use-after-free.
   *
   * <p>When you send a message through gRPC, the following happens: 1. gRPC immediately serializes
   * the message, eventually calling asInputStream above. 2. gRPC buffers the serialized message for
   * sending. 3. Later, gRPC will actually write out the message.
   *
   * <p>The problem with this is that when the zero-copy optimization is enabled, Flight
   * "serializes" the message by handing gRPC references to Arrow data. That means we need a way to
   * keep the Arrow buffers valid until gRPC actually writes them, else, we'll read invalid data or
   * segfault. gRPC doesn't know anything about Arrow buffers, either.
   *
   * <p>This class solves that issue by bridging Arrow and Netty/gRPC. We increment the refcnt on a
   * set of Arrow backing buffers and decrement them once the Netty buffers are freed by gRPC.
   *
   * <p>It is also used for compressed bodies, which only the stream refers to.
   */
  private static final class ArrowBufRetainingCompositeByteBuf extends CompositeByteBuf {
    // Arrow buffers that back the Netty ByteBufs here; ByteBufs held by this class are
    // either slices of one of the ArrowBufs or independently allocated.
    final List<ArrowBuf> backingBuffers;
    boolean freed;

    ArrowBufRetainingCompositeByteBuf(
        int maxNumComponents, Iterable<ByteBuf> buffers, List<ArrowBuf> backingBuffers) {
      super(UnpooledByteBufAllocator.DEFAULT, /* direct */ true, maxNumComponents, buffers);
      this.backingBuffers = backingBuffers;
      this.freed = false;
      // N.B. the Netty superclass avoids enhanced-for to reduce GC pressure, so follow that here
      for (int i = 0; i < backingBuffers.size(); i++) {
        backingBuffers.get(i).getReferenceManager().retain();
      }
    }

    @Override
    protected void deallocate() {
      super.deallocate();
      if (freed) {
        return;
      }
      freed = true;
      for (int i = 0; i < backingBuffers.size(); i++) {
        backingBuffers.get(i).getReferenceManager().release();
      }
    }
  }

  private static class DrainableByteBufInputStream extends ByteBufInputStream implements Drainable {

    private final CompositeByteBuf buf;
    private final boolean isZeroCopy;

    public DrainableByteBufInputStream(CompositeByteBuf buffer, boolean isZeroCopy) {
      super(buffer, buffer.readableBytes(), true);
      this.buf = buffer;
      this.isZeroCopy = isZeroCopy;
    }

    @Override
    public int drainTo(OutputStream target) throws IOException {
      int size = buf.readableBytes();
      AddWritableBuffer.add(buf, target, isZeroCopy);
      return size;
    }

    @Override
    public void close() {
      buf.release();
    }
  }

  public static Marshaller<ArrowMessage> createMarshaller(BufferAllocator allocator) {
    return new ArrowMessageHolderMarshaller(allocator);
  }

  private static class ArrowMessageHolderMarshaller implements Marshaller<ArrowMessage> {

    private final BufferAllocator allocator;

    public ArrowMessageHolderMarshaller(BufferAllocator allocator) {
      this.allocator = allocator;
    }

    @Override
    public InputStream stream(ArrowMessage value) {
      return value.asInputStream(allocator);
    }

    @Override
    public ArrowMessage parse(InputStream stream) {
      return ArrowMessage.frame(allocator, stream);
    }
  }

  @Override
  public void close() throws Exception {
    AutoCloseables.close(Iterables.concat(bufs, Collections.singletonList(appMetadata)));
  }
}
