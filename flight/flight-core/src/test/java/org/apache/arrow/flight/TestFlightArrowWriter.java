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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.netty.NettyChannelBuilder;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.Channels;
import java.nio.channels.WritableByteChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.apache.arrow.flatbuf.Message;
import org.apache.arrow.flatbuf.MessageHeader;
import org.apache.arrow.flatbuf.RecordBatch;
import org.apache.arrow.flight.impl.Flight;
import org.apache.arrow.flight.impl.FlightServiceGrpc;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.util.AutoCloseables;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.compression.CompressionUtil.CodecType;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Flight writers started with an {@link org.apache.arrow.vector.ipc.ArrowWriter}, in particular one
 * that passes the record batches of a compressed IPC stream on without decompressing them.
 */
public class TestFlightArrowWriter {

  // ---- Application code ----
  //
  // What an application writes to serve a compressed IPC stream (e.g. a file) over Flight without
  // decompressing it: a minimal subclass of each of ArrowStreamReader and ArrowStreamWriter, using
  // only their public methods and protected hooks. The same writer also writes to a channel, as
  // any ArrowWriter does (see testRawBatchWriterWritesToChannel).

  /** Reads an IPC stream, keeping each record batch as it was read instead of loading it. */
  static final class RawBatchReader extends ArrowStreamReader {
    private ArrowRecordBatch batch;

    RawBatchReader(InputStream in, BufferAllocator allocator) {
      super(in, allocator);
    }

    @Override
    protected void loadRecordBatch(ArrowRecordBatch batch) {
      if (this.batch != null) {
        this.batch.close();
      }
      this.batch = batch; // as it was read, e.g. compressed
    }

    /** The batch that {@link #loadNextBatch()} read. The caller takes ownership of it. */
    ArrowRecordBatch takeBatch() {
      final ArrowRecordBatch taken = batch;
      batch = null;
      return taken;
    }

    @Override
    public void close(boolean closeReadSource) throws IOException {
      if (batch != null) {
        batch.close();
      }
      super.close(closeReadSource);
    }
  }

  /** Writes the batches that a {@link RawBatchReader} reads, as they are. */
  static final class RawBatchWriter extends ArrowStreamWriter {
    private final RawBatchReader reader;

    /**
     * A writer without a channel, e.g. for Flight.
     *
     * @param option Applies to the dictionaries, which the reader decompresses as it reads them.
     */
    RawBatchWriter(RawBatchReader reader, IpcOption option) throws IOException {
      super(reader.getVectorSchemaRoot(), reader, option);
      this.reader = reader;
    }

    /** A writer of an IPC stream to {@code out}. */
    RawBatchWriter(RawBatchReader reader, IpcOption option, WritableByteChannel out)
        throws IOException {
      super(reader.getVectorSchemaRoot(), reader, out, option);
      this.reader = reader;
    }

    @Override
    public void writeBatch() throws IOException {
      try (ArrowRecordBatch batch = reader.takeBatch()) {
        writeBatch(batch);
      }
    }
  }

  /**
   * Serves the IPC stream {@code ipc} on a Flight stream, without decompressing its batches.
   *
   * @return The bytes the writer wrote.
   */
  static long serve(
      byte[] ipc, IpcOption option, BufferAllocator allocator, OutboundStreamListener listener)
      throws IOException {
    try (RawBatchReader reader = new RawBatchReader(new ByteArrayInputStream(ipc), allocator);
        RawBatchWriter writer = new RawBatchWriter(reader, option)) {
      listener.start(writer);
      while (reader.loadNextBatch()) {
        listener.putNext();
      }
      listener.completed();
      return writer.bytesWritten();
    }
  }

  // ---- Fixtures ----

  private static final int ROWS = 5_000;
  private static final int BATCHES = 3;
  private static final String[] DICTIONARY = {"alpha", "beta", "gamma"};
  private static final DictionaryEncoding ENCODING =
      new DictionaryEncoding(7L, /* ordered */ false, new ArrowType.Int(32, true));
  private static final Field ENCODED =
      new Field(
          "encoded",
          new FieldType(true, new ArrowType.Int(32, true), ENCODING),
          Collections.emptyList());

  /** The schema of the data, whose batches carry the dictionary indices. */
  private static final Schema SCHEMA =
      new Schema(Arrays.asList(Field.notNullable("i", new ArrowType.Int(32, true)), ENCODED));

  private BufferAllocator allocator;
  private BufferAllocator appAllocator;
  private Producer producer;
  private FlightServer server;
  private FlightClient client;

  @BeforeEach
  public void setUp() throws Exception {
    allocator = new RootAllocator(Long.MAX_VALUE);
    appAllocator = allocator.newChildAllocator("app", 0, Long.MAX_VALUE);
    producer = new Producer();
    server =
        FlightServer.builder(
                allocator, Location.forGrpcInsecure(FlightTestUtil.LOCALHOST, 0), producer)
            .build()
            .start();
    client =
        FlightClient.builder(allocator, Location.forGrpcInsecure("localhost", server.getPort()))
            .build();
  }

  @AfterEach
  public void tearDown() throws Exception {
    // Closing the allocators fails the test if anything leaked.
    AutoCloseables.close(client, server, appAllocator, allocator);
  }

  /** The codec of the IPC stream's batches, and the codec the writer is given. */
  static Stream<Arguments> codecs() {
    return Stream.of(
        Arguments.of(CodecType.NO_COMPRESSION, CodecType.NO_COMPRESSION),
        Arguments.of(CodecType.ZSTD, CodecType.ZSTD),
        Arguments.of(CodecType.ZSTD, CodecType.NO_COMPRESSION),
        Arguments.of(CodecType.LZ4_FRAME, CodecType.ZSTD),
        Arguments.of(CodecType.NO_COMPRESSION, CodecType.ZSTD));
  }

  /** A server serves a compressed IPC stream with DoGet, to several calls. */
  @ParameterizedTest
  @MethodSource("codecs")
  public void testDoGetServesIpcStream(CodecType ipcCodec, CodecType writerCodec) throws Exception {
    producer.serve(ipcStream(ipcCodec), option(writerCodec));
    for (int call = 0; call < 3; call++) {
      try (FlightStream stream = client.getStream(new Ticket(new byte[0]))) {
        verifyStream(stream);
      }
    }
  }

  /**
   * The batches are sent byte for byte as they were read: their codec and body are those of the IPC
   * stream. The dictionaries are compressed by Flight with the writer's codec.
   */
  @ParameterizedTest
  @MethodSource("codecs")
  public void testWireFormat(CodecType ipcCodec, CodecType writerCodec) throws Exception {
    final byte[] ipc = ipcStream(ipcCodec);
    producer.serve(ipc, option(writerCodec));
    final List<byte[]> bodies = new ArrayList<>();
    try (RawBatchReader reader = new RawBatchReader(new ByteArrayInputStream(ipc), appAllocator)) {
      while (reader.loadNextBatch()) {
        try (ArrowRecordBatch batch = reader.takeBatch()) {
          assertEquals(ipcCodec.getType(), batch.getBodyCompression().getCodec());
          bodies.add(paddedBody(batch));
        }
      }
    }

    int batch = 0;
    int dictionaries = 0;
    for (Flight.FlightData data : doGetRaw()) {
      final Message header = Message.getRootAsMessage(data.getDataHeader().asReadOnlyByteBuffer());
      if (header.headerType() == MessageHeader.DictionaryBatch) {
        final org.apache.arrow.flatbuf.DictionaryBatch dictionary =
            (org.apache.arrow.flatbuf.DictionaryBatch)
                header.header(new org.apache.arrow.flatbuf.DictionaryBatch());
        assertEquals(writerCodec.getType(), codecByte(dictionary.data().compression()));
        dictionaries++;
      } else if (header.headerType() == MessageHeader.RecordBatch) {
        final RecordBatch recordBatch = (RecordBatch) header.header(new RecordBatch());
        assertEquals(ipcCodec.getType(), codecByte(recordBatch.compression()));
        assertArrayEquals(bodies.get(batch), data.getDataBody().toByteArray());
        batch++;
      }
    }
    assertEquals(1, dictionaries);
    assertEquals(BATCHES, batch);
  }

  /** A client sends a compressed IPC stream with DoPut. The schema carries the descriptor. */
  @ParameterizedTest
  @MethodSource("codecs")
  public void testDoPut(CodecType ipcCodec, CodecType writerCodec) throws Exception {
    final FlightClient.ClientStreamListener listener =
        client.startPut(FlightDescriptor.path("put"), new AsyncPutListener());
    serve(ipcStream(ipcCodec), option(writerCodec), appAllocator, listener);
    listener.getResult();
    assertEquals(FlightDescriptor.path("put"), producer.putDescriptor);
    assertEquals(BATCHES * ROWS, producer.putRows);
  }

  /** A DoExchange server sends application metadata with each batch, with putNext(metadata). */
  @Test
  public void testDoExchangeWithMetadata() throws Exception {
    producer.serve(ipcStream(CodecType.ZSTD), option(CodecType.ZSTD));
    try (FlightClient.ExchangeReaderWriter exchange =
        client.doExchange(FlightDescriptor.command(new byte[0]))) {
      exchange.getWriter().completed();
      final FlightStream reader = exchange.getReader();
      int batches = 0;
      while (reader.next()) {
        assertEquals(batches, reader.getLatestMetadata().getInt(0));
        assertEquals(ROWS, reader.getRoot().getRowCount());
        batches++;
      }
      assertEquals(BATCHES, batches);
    }
  }

  /**
   * A plain ArrowStreamWriter over a root, which the application refills, sends the root's contents
   * compressed by Flight with the writer's codec, as a stream started with the root would.
   */
  @ParameterizedTest
  @MethodSource("writerCodecs")
  public void testRootWriter(CodecType writerCodec) throws Exception {
    producer.serveRoot(option(writerCodec));
    try (FlightStream stream = client.getStream(new Ticket(new byte[0]))) {
      verifyStream(stream);
    }
    int batches = 0;
    for (Flight.FlightData data : doGetRaw()) {
      final Message header = Message.getRootAsMessage(data.getDataHeader().asReadOnlyByteBuffer());
      if (header.headerType() == MessageHeader.RecordBatch) {
        final RecordBatch recordBatch = (RecordBatch) header.header(new RecordBatch());
        assertEquals(writerCodec.getType(), codecByte(recordBatch.compression()));
        batches++;
      }
    }
    assertEquals(BATCHES, batches);
  }

  /**
   * A writer given to Flight counts the bytes of the Flight messages it has sent: exactly what the
   * client receives, compressed or not.
   */
  @ParameterizedTest
  @MethodSource("codecs")
  public void testBytesWritten(CodecType ipcCodec, CodecType writerCodec) throws Exception {
    producer.serve(ipcStream(ipcCodec), option(writerCodec));
    final long received = doGetRaw().stream().mapToLong(Flight.FlightData::getSerializedSize).sum();
    assertEquals(received, producer.bytesWritten);

    producer.serveRoot(option(writerCodec));
    final long receivedFromRoot =
        doGetRaw().stream().mapToLong(Flight.FlightData::getSerializedSize).sum();
    assertEquals(receivedFromRoot, producer.bytesWritten);
  }

  static Stream<CodecType> writerCodecs() {
    return Stream.of(CodecType.NO_COMPRESSION, CodecType.ZSTD, CodecType.LZ4_FRAME);
  }

  /**
   * The application's writer is an ordinary ArrowWriter: without Flight, it copies an IPC stream to
   * its channel, and the copy's batches are still compressed.
   */
  @Test
  public void testRawBatchWriterWritesToChannel() throws Exception {
    final ByteArrayOutputStream copy = new ByteArrayOutputStream();
    try (RawBatchReader reader =
            new RawBatchReader(new ByteArrayInputStream(ipcStream(CodecType.ZSTD)), appAllocator);
        RawBatchWriter writer =
            new RawBatchWriter(reader, IpcOption.DEFAULT, Channels.newChannel(copy))) {
      writer.start();
      while (reader.loadNextBatch()) {
        writer.writeBatch();
      }
      writer.end();
    }
    try (RawBatchReader reader =
        new RawBatchReader(new ByteArrayInputStream(copy.toByteArray()), appAllocator)) {
      while (reader.loadNextBatch()) {
        try (ArrowRecordBatch batch = reader.takeBatch()) {
          assertEquals(CodecType.ZSTD.getType(), batch.getBodyCompression().getCodec());
        }
      }
    }
    try (ArrowStreamReader reader =
        new ArrowStreamReader(new ByteArrayInputStream(copy.toByteArray()), appAllocator)) {
      int batch = 0;
      while (reader.loadNextBatch()) {
        verifyBatch(reader.getVectorSchemaRoot(), batch++);
      }
      assertEquals(BATCHES, batch);
      verifyDictionary(reader);
    }
  }

  /** Misuse fails on the writer with a clear error, and never leaks the metadata. */
  @Test
  public void testMisuse() throws Exception {
    final FlightClient.ClientStreamListener listener =
        client.startPut(FlightDescriptor.path("misuse"), new AsyncPutListener());
    final ArrowBuf beforeStart = appAllocator.buffer(8);
    final FlightRuntimeException notStarted =
        assertThrows(FlightRuntimeException.class, () -> listener.putNext(beforeStart));
    assertTrue(notStarted.getMessage().contains("not started"), notStarted.getMessage());
    // As before this feature, putNext(ArrowBuf) leaves the metadata to the caller if not started.
    beforeStart.close();

    final Schema oneColumn = new Schema(Collections.singletonList(SCHEMA.getFields().get(0)));
    try (RawBatchReader reader =
            new RawBatchReader(new ByteArrayInputStream(ipcStream(CodecType.ZSTD)), appAllocator);
        VectorSchemaRoot root = VectorSchemaRoot.create(oneColumn, appAllocator);
        // Declares a single column, but writes the IPC stream's batches of two.
        MismatchedWriter mismatched = new MismatchedWriter(root, reader);
        ArrowStreamWriter withChannel =
            new ArrowStreamWriter(root, null, Channels.newChannel(new ByteArrayOutputStream()))) {
      // A writer with a channel writes to it, not to Flight.
      final IllegalStateException hasChannel =
          assertThrows(IllegalStateException.class, () -> listener.start(withChannel));
      assertTrue(hasChannel.getMessage().contains("channel"), hasChannel.getMessage());

      listener.start(mismatched);
      assertThrows(IllegalStateException.class, () -> listener.start(mismatched));

      // The writer writes nothing as there is no batch.
      final ArrowBuf noBatch = appAllocator.buffer(8);
      final IllegalStateException nothing =
          assertThrows(IllegalStateException.class, () -> listener.putNext(noBatch));
      assertTrue(nothing.getMessage().contains("no record batch"), nothing.getMessage());
      assertEquals(0, noBatch.refCnt());

      // The batch does not match the schema.
      assertTrue(reader.loadNextBatch());
      final ArrowBuf wrongBatch = appAllocator.buffer(8);
      assertThrows(IllegalArgumentException.class, () -> listener.putNext(wrongBatch));
      assertEquals(0, wrongBatch.refCnt());
    }
    listener.error(CallStatus.CANCELLED.withDescription("test").toRuntimeException());
    assertThrows(FlightRuntimeException.class, listener::getResult);
  }

  /** Writes the batches of a reader, as they are, whatever its root's schema. */
  private static final class MismatchedWriter extends ArrowStreamWriter {
    private final RawBatchReader reader;

    MismatchedWriter(VectorSchemaRoot root, RawBatchReader reader) {
      super(root, null, IpcOption.DEFAULT);
      this.reader = reader;
    }

    @Override
    public void writeBatch() throws IOException {
      final ArrowRecordBatch batch = reader.takeBatch();
      if (batch == null) {
        return;
      }
      try (batch) {
        writeBatch(batch);
      }
    }
  }

  // ---- Helpers ----

  private static IpcOption option(CodecType codec) {
    return codec == CodecType.NO_COMPRESSION
        ? IpcOption.DEFAULT
        : IpcOption.DEFAULT.withCompression(codec);
  }

  private static byte codecByte(org.apache.arrow.flatbuf.BodyCompression compression) {
    return compression == null ? CodecType.NO_COMPRESSION.getType() : compression.codec();
  }

  private static byte[] paddedBody(ArrowRecordBatch batch) {
    final ByteArrayOutputStream body = new ByteArrayOutputStream();
    for (ArrowBuf buf : batch.getBuffers()) {
      final byte[] bytes = new byte[(int) buf.readableBytes()];
      buf.getBytes(buf.readerIndex(), bytes);
      body.writeBytes(bytes);
      body.writeBytes(new byte[(8 - bytes.length % 8) % 8]);
    }
    return body.toByteArray();
  }

  private List<Flight.FlightData> doGetRaw() throws InterruptedException {
    final List<Flight.FlightData> messages = new ArrayList<>();
    final ManagedChannel channel =
        NettyChannelBuilder.forAddress("localhost", server.getPort()).usePlaintext().build();
    try {
      FlightServiceGrpc.newBlockingStub(channel)
          .doGet(Flight.Ticket.newBuilder().setTicket(ByteString.EMPTY).build())
          .forEachRemaining(messages::add);
    } finally {
      channel.shutdownNow().awaitTermination(30, TimeUnit.SECONDS);
    }
    return messages;
  }

  /** An IPC stream of SCHEMA, with batches compressed with the given codec. */
  private byte[] ipcStream(CodecType codec) throws IOException {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (VectorSchemaRoot root = VectorSchemaRoot.create(SCHEMA, appAllocator);
        DictionaryProvider.MapDictionaryProvider dictionaries = dictionaries(appAllocator);
        ArrowStreamWriter writer =
            new ArrowStreamWriter(root, dictionaries, Channels.newChannel(out), option(codec))) {
      writer.start();
      for (int b = 0; b < BATCHES; b++) {
        fill(root, b);
        writer.writeBatch();
      }
      writer.end();
    }
    return out.toByteArray();
  }

  private static void fill(VectorSchemaRoot root, int batch) {
    final IntVector ints = (IntVector) root.getVector("i");
    final IntVector indices = (IntVector) root.getVector("encoded");
    ints.allocateNew(ROWS);
    indices.allocateNew(ROWS);
    for (int row = 0; row < ROWS; row++) {
      ints.set(row, batch * ROWS + row);
      indices.set(row, (row + batch) % DICTIONARY.length);
    }
    ints.setValueCount(ROWS);
    indices.setValueCount(ROWS);
    root.setRowCount(ROWS);
  }

  private static DictionaryProvider.MapDictionaryProvider dictionaries(BufferAllocator allocator) {
    final VarCharVector values = new VarCharVector("dictionary", allocator);
    values.allocateNew();
    for (int i = 0; i < DICTIONARY.length; i++) {
      values.setSafe(i, DICTIONARY[i].getBytes(StandardCharsets.UTF_8));
    }
    values.setValueCount(DICTIONARY.length);
    final DictionaryProvider.MapDictionaryProvider provider =
        new DictionaryProvider.MapDictionaryProvider();
    provider.put(new Dictionary(values, ENCODING));
    return provider;
  }

  private static void verifyBatch(VectorSchemaRoot root, int batch) {
    assertEquals(ROWS, root.getRowCount());
    final IntVector ints = (IntVector) root.getVector("i");
    final IntVector indices = (IntVector) root.getVector("encoded");
    for (int row = 0; row < ROWS; row++) {
      assertEquals(batch * ROWS + row, ints.get(row));
      assertEquals((row + batch) % DICTIONARY.length, indices.get(row));
    }
  }

  private static void verifyDictionary(DictionaryProvider provider) {
    final VarCharVector dictionary = (VarCharVector) provider.lookup(ENCODING.getId()).getVector();
    assertEquals(DICTIONARY.length, dictionary.getValueCount());
    for (int i = 0; i < DICTIONARY.length; i++) {
      assertEquals(DICTIONARY[i], dictionary.getObject(i).toString());
    }
  }

  private static void verifyStream(FlightStream stream) {
    int batch = 0;
    while (stream.next()) {
      verifyBatch(stream.getRoot(), batch++);
    }
    assertEquals(BATCHES, batch);
    verifyDictionary(stream.getDictionaryProvider());
  }

  /** Serves an IPC stream or a root, and checks what DoPut receives. */
  private final class Producer extends NoOpFlightProducer {
    private byte[] ipc; // null: serve a root
    private IpcOption option;
    volatile FlightDescriptor putDescriptor;
    // What the writer of the last DoGet reported.
    volatile long bytesWritten;
    volatile long putRows;

    void serve(byte[] ipc, IpcOption option) {
      this.ipc = ipc;
      this.option = option;
    }

    void serveRoot(IpcOption option) {
      this.ipc = null;
      this.option = option;
    }

    @Override
    public void getStream(CallContext context, Ticket ticket, ServerStreamListener listener) {
      try {
        if (ipc != null) {
          bytesWritten = TestFlightArrowWriter.serve(ipc, option, allocator, listener);
          return;
        }
        // A root the application refills, written by a plain ArrowStreamWriter.
        try (VectorSchemaRoot root = VectorSchemaRoot.create(SCHEMA, allocator);
            DictionaryProvider.MapDictionaryProvider dictionaries = dictionaries(allocator);
            ArrowStreamWriter writer = new ArrowStreamWriter(root, dictionaries, option)) {
          listener.start(writer);
          for (int b = 0; b < BATCHES; b++) {
            fill(root, b);
            listener.putNext();
          }
          listener.completed();
          bytesWritten = writer.bytesWritten();
        }
      } catch (IOException e) {
        listener.error(e);
      }
    }

    /** Sends the IPC stream with each batch's index as metadata. */
    @Override
    public void doExchange(CallContext context, FlightStream reader, ServerStreamListener writer) {
      try (RawBatchReader ipcReader = new RawBatchReader(new ByteArrayInputStream(ipc), allocator);
          RawBatchWriter ipcWriter = new RawBatchWriter(ipcReader, option)) {
        writer.start(ipcWriter);
        for (int batch = 0; ipcReader.loadNextBatch(); batch++) {
          final ArrowBuf metadata = allocator.buffer(4);
          metadata.writeInt(batch);
          writer.putNext(metadata);
        }
        while (reader.next()) {
          // Drain the client's stream.
        }
        writer.completed();
      } catch (IOException e) {
        writer.error(e);
      }
    }

    @Override
    public Runnable acceptPut(
        CallContext context, FlightStream flightStream, StreamListener<PutResult> ackStream) {
      return () -> {
        putDescriptor = flightStream.getDescriptor();
        long rows = 0;
        int batch = 0;
        while (flightStream.next()) {
          verifyBatch(flightStream.getRoot(), batch++);
          rows += flightStream.getRoot().getRowCount();
        }
        verifyDictionary(flightStream.getDictionaryProvider());
        putRows = rows;
        ackStream.onCompleted();
      };
    }
  }
}
