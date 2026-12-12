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
import java.nio.channels.Channels;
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
import org.apache.arrow.vector.VectorUnloader;
import org.apache.arrow.vector.compression.CompressionCodec;
import org.apache.arrow.vector.compression.CompressionUtil;
import org.apache.arrow.vector.compression.CompressionUtil.CodecType;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.ipc.ReadChannel;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.ipc.message.MessageChannelReader;
import org.apache.arrow.vector.ipc.message.MessageResult;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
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

/** Flight writers send ArrowRecordBatches that the application already has, e.g. compressed. */
public class TestFlightPrecompressedBatches {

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

  /** The schema the application declares; its batches carry the dictionary indices. */
  private static final Schema SCHEMA =
      new Schema(Arrays.asList(Field.notNullable("i", new ArrowType.Int(32, true)), ENCODED));

  private BufferAllocator allocator;
  private BufferAllocator cacheAllocator;
  private Producer producer;
  private FlightServer server;
  private FlightClient client;

  @BeforeEach
  public void setUp() throws Exception {
    allocator = new RootAllocator(Long.MAX_VALUE);
    cacheAllocator = allocator.newChildAllocator("cache", 0, Long.MAX_VALUE);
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
    AutoCloseables.close(client, server, producer, cacheAllocator, allocator);
  }

  /** The codec the batches were compressed with in advance, and the codec the stream is given. */
  static Stream<Arguments> codecs() {
    return Stream.of(
        Arguments.of(CodecType.NO_COMPRESSION, CodecType.NO_COMPRESSION),
        Arguments.of(CodecType.ZSTD, CodecType.ZSTD),
        Arguments.of(CodecType.ZSTD, CodecType.NO_COMPRESSION),
        Arguments.of(CodecType.LZ4_FRAME, CodecType.ZSTD),
        Arguments.of(CodecType.NO_COMPRESSION, CodecType.ZSTD));
  }

  /**
   * A server caches compressed batches once and serves them to several DoGets, without compressing
   * again, and closes them while gRPC may still be sending.
   */
  @ParameterizedTest
  @MethodSource("codecs")
  public void testDoGetServesCachedBatches(CodecType batchCodec, CodecType streamCodec)
      throws Exception {
    producer.cache(compressedBatches(batchCodec), streamOption(streamCodec));
    for (int call = 0; call < 3; call++) {
      try (FlightStream stream = client.getStream(new Ticket(new byte[0]))) {
        verifyStream(stream);
      }
    }
  }

  /** The batches are sent byte for byte: their codec and body are those the application made. */
  @ParameterizedTest
  @MethodSource("codecs")
  public void testWireFormat(CodecType batchCodec, CodecType streamCodec) throws Exception {
    final List<ArrowRecordBatch> batches = compressedBatches(batchCodec);
    producer.cache(batches, streamOption(streamCodec));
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
    int batch = 0;
    for (Flight.FlightData data : messages) {
      final Message header = Message.getRootAsMessage(data.getDataHeader().asReadOnlyByteBuffer());
      if (header.headerType() == MessageHeader.DictionaryBatch) {
        final org.apache.arrow.flatbuf.DictionaryBatch dictionary =
            (org.apache.arrow.flatbuf.DictionaryBatch)
                header.header(new org.apache.arrow.flatbuf.DictionaryBatch());
        // Dictionaries are still compressed by Flight, with the stream's codec.
        assertEquals(codecByte(streamCodec), codecByte(dictionary.data().compression()));
      } else if (header.headerType() == MessageHeader.RecordBatch) {
        final RecordBatch recordBatch = (RecordBatch) header.header(new RecordBatch());
        assertEquals(codecByte(batchCodec), codecByte(recordBatch.compression()));
        assertArrayEquals(paddedBody(batches.get(batch)), data.getDataBody().toByteArray());
        batch++;
      }
    }
    assertEquals(BATCHES, batch);
  }

  /**
   * A client writes compressed batches with DoPut, closing each one as soon as it is sent: Flight
   * keeps its own references while gRPC needs them.
   */
  @ParameterizedTest
  @MethodSource("codecs")
  public void testDoPutClosesEachBatchRightAway(CodecType batchCodec, CodecType streamCodec)
      throws Exception {
    final FlightClient.ClientStreamListener listener =
        client.startPut(FlightDescriptor.path("put"), new AsyncPutListener());
    try (DictionaryProvider.MapDictionaryProvider dictionaries = dictionaries(cacheAllocator)) {
      listener.start(SCHEMA, dictionaries, streamOption(streamCodec));
      for (ArrowRecordBatch batch : compressedBatches(batchCodec)) {
        try (batch) {
          listener.putNext(batch, null);
        }
      }
      listener.completed();
      listener.getResult();
    }
    assertEquals(BATCHES * ROWS, producer.putRows);
  }

  /**
   * Batches read straight from a compressed IPC stream (e.g. a file) are sent on without being
   * decompressed.
   */
  @Test
  public void testPassThroughIpcStream() throws Exception {
    final Schema schema = new Schema(Collections.singletonList(SCHEMA.getFields().get(0)));
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, cacheAllocator);
        ArrowStreamWriter writer =
            new ArrowStreamWriter(
                root,
                null,
                Channels.newChannel(out),
                IpcOption.DEFAULT.withCompression(CodecType.ZSTD))) {
      writer.start();
      for (int b = 0; b < BATCHES; b++) {
        fill((IntVector) root.getVector(0), b);
        root.setRowCount(ROWS);
        writer.writeBatch();
      }
      writer.end();
    }

    final List<ArrowRecordBatch> batches = new ArrayList<>();
    final Schema read;
    try (MessageChannelReader reader =
        new MessageChannelReader(
            new ReadChannel(Channels.newChannel(new ByteArrayInputStream(out.toByteArray()))),
            cacheAllocator)) {
      read = MessageSerializer.deserializeSchema(reader.readNext().getMessage());
      MessageResult result;
      while ((result = reader.readNext()) != null) {
        batches.add(
            MessageSerializer.deserializeRecordBatch(result.getMessage(), result.getBodyBuffer()));
      }
    }
    assertEquals(CodecType.ZSTD.getType(), batches.get(0).getBodyCompression().getCodec());

    final FlightClient.ClientStreamListener listener =
        client.startPut(FlightDescriptor.path("ipc"), new AsyncPutListener());
    listener.start(read, null, IpcOption.DEFAULT);
    for (ArrowRecordBatch batch : batches) {
      try (batch) {
        listener.putNext(batch, null);
      }
    }
    listener.completed();
    listener.getResult();
    assertEquals(BATCHES * ROWS, producer.putRows);
  }

  /**
   * A batch that does not match the stream's schema fails on the writer, not on the peer, and the
   * metadata is released.
   */
  @Test
  public void testMismatchedBatchFailsOnWriter() throws Exception {
    final FlightClient.ClientStreamListener listener =
        client.startPut(FlightDescriptor.path("bad"), new AsyncPutListener());
    final Schema oneColumn = new Schema(Collections.singletonList(SCHEMA.getFields().get(0)));
    listener.start(oneColumn, null, IpcOption.DEFAULT);
    final List<ArrowRecordBatch> batches = compressedBatches(CodecType.ZSTD);
    try {
      final ArrowBuf metadata = cacheAllocator.buffer(8);
      assertThrows(
          IllegalArgumentException.class, () -> listener.putNext(batches.get(0), metadata));
      assertEquals(0, metadata.refCnt());
    } finally {
      AutoCloseables.close(batches);
    }
    listener.error(CallStatus.CANCELLED.withDescription("test").toRuntimeException());
    assertThrows(FlightRuntimeException.class, listener::getResult);
  }

  /** A batch laid out without 8-byte alignment is still sent correctly: Flight realigns it. */
  @Test
  public void testUnalignedBatch() throws Exception {
    final List<ArrowRecordBatch> unaligned = new ArrayList<>();
    for (ArrowRecordBatch batch : compressedBatches(CodecType.ZSTD)) {
      try (batch) {
        unaligned.add(
            new ArrowRecordBatch(
                batch.getLength(),
                batch.getNodes(),
                batch.getBuffers(),
                batch.getBodyCompression(),
                batch.getVariadicBufferCounts(),
                /* alignBuffers */ false,
                /* retainBuffers */ true));
      }
    }
    assertTrue(
        unaligned.get(0).getBuffersLayout().stream().anyMatch(b -> b.getOffset() % 8 != 0),
        "the test needs a buffer that is not aligned");
    producer.cache(unaligned, IpcOption.DEFAULT);
    try (FlightStream stream = client.getStream(new Ticket(new byte[0]))) {
      verifyStream(stream);
    }
  }

  /** DoExchange servers send cached batches too, with application metadata. */
  @ParameterizedTest
  @MethodSource("codecs")
  public void testDoExchangeWithMetadata(CodecType batchCodec, CodecType streamCodec)
      throws Exception {
    producer.cache(compressedBatches(batchCodec), streamOption(streamCodec));
    try (FlightClient.ExchangeReaderWriter exchange =
        client.doExchange(FlightDescriptor.command(new byte[0]))) {
      exchange.getWriter().completed();
      final FlightStream reader = exchange.getReader();
      int batches = 0;
      while (reader.next()) {
        assertEquals(ROWS, reader.getLatestMetadata().getInt(0));
        batches++;
      }
      assertEquals(BATCHES, batches);
    }
  }

  /** A stream started with a root can interleave the root's contents and supplied batches. */
  @Test
  public void testMixRootAndBatches() throws Exception {
    final List<ArrowRecordBatch> batches = compressedBatches(CodecType.ZSTD);
    final FlightClient.ClientStreamListener listener;
    try (VectorSchemaRoot root = VectorSchemaRoot.create(SCHEMA, cacheAllocator);
        DictionaryProvider.MapDictionaryProvider dictionaries = dictionaries(cacheAllocator)) {
      listener =
          client.startPut(
              FlightDescriptor.path("mixed"), root, dictionaries, new AsyncPutListener());
      for (ArrowRecordBatch batch : batches) {
        try (batch) {
          listener.putNext(batch, null);
        }
        fill((IntVector) root.getVector("i"), 0);
        final IntVector indices = (IntVector) root.getVector("encoded");
        indices.allocateNew(ROWS);
        indices.setValueCount(ROWS);
        root.setRowCount(ROWS);
        listener.putNext();
      }
      listener.completed();
      listener.getResult();
    }
    assertEquals(2 * BATCHES * ROWS, producer.putRows);
  }

  /** Misuse fails on the writer with a clear error, and never leaks the metadata. */
  @Test
  public void testMisuse() throws Exception {
    final List<ArrowRecordBatch> batches = compressedBatches(CodecType.ZSTD);
    final FlightClient.ClientStreamListener listener =
        client.startPut(FlightDescriptor.path("misuse"), new AsyncPutListener());
    try (DictionaryProvider.MapDictionaryProvider dictionaries = dictionaries(cacheAllocator)) {
      final ArrowBuf beforeStart = cacheAllocator.buffer(8);
      final FlightRuntimeException notStarted =
          assertThrows(
              FlightRuntimeException.class, () -> listener.putNext(batches.get(0), beforeStart));
      assertTrue(notStarted.getMessage().contains("not started"), notStarted.getMessage());
      assertEquals(0, beforeStart.refCnt());

      listener.start(SCHEMA, dictionaries, IpcOption.DEFAULT);
      assertThrows(
          IllegalStateException.class,
          () -> listener.start(SCHEMA, dictionaries, IpcOption.DEFAULT));

      // Started without a root, there is no root to send.
      final ArrowBuf noRoot = cacheAllocator.buffer(8);
      final FlightRuntimeException rootless =
          assertThrows(FlightRuntimeException.class, () -> listener.putNext(noRoot));
      assertTrue(rootless.getMessage().contains("putNext(ArrowRecordBatch"), rootless.getMessage());
      assertEquals(0, noRoot.refCnt());

      listener.putNext(batches.get(0), null);
      listener.completed();
      listener.getResult();
    } finally {
      AutoCloseables.close(batches);
    }
    assertEquals(ROWS, producer.putRows);
  }

  /** A schema with a dictionary-encoded field needs the dictionary. */
  @Test
  public void testMissingDictionary() throws Exception {
    final FlightClient.ClientStreamListener listener =
        client.startPut(FlightDescriptor.path("nodict"), new AsyncPutListener());
    assertThrows(RuntimeException.class, () -> listener.start(SCHEMA, null, IpcOption.DEFAULT));
    listener.error(CallStatus.CANCELLED.withDescription("test").toRuntimeException());
    assertThrows(FlightRuntimeException.class, listener::getResult);
  }

  // ---- Helpers ----

  private static IpcOption streamOption(CodecType codec) {
    return codec == CodecType.NO_COMPRESSION
        ? IpcOption.DEFAULT
        : IpcOption.DEFAULT.withCompression(codec);
  }

  private static byte codecByte(org.apache.arrow.flatbuf.BodyCompression compression) {
    return compression == null ? CodecType.NO_COMPRESSION.getType() : compression.codec();
  }

  private static byte codecByte(CodecType codec) {
    return codec.getType();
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

  /** Batches of SCHEMA, compressed in advance with the given codec. The caller closes them. */
  private List<ArrowRecordBatch> compressedBatches(CodecType codecType) {
    final CompressionCodec codec = CompressionUtil.createCodec(streamOption(codecType));
    final List<ArrowRecordBatch> batches = new ArrayList<>();
    try (VectorSchemaRoot root = VectorSchemaRoot.create(SCHEMA, cacheAllocator)) {
      final VectorUnloader unloader = new VectorUnloader(root, true, codec, true);
      for (int b = 0; b < BATCHES; b++) {
        fill((IntVector) root.getVector("i"), b);
        final IntVector indices = (IntVector) root.getVector("encoded");
        indices.allocateNew(ROWS);
        for (int row = 0; row < ROWS; row++) {
          indices.set(row, (row + b) % DICTIONARY.length);
        }
        indices.setValueCount(ROWS);
        root.setRowCount(ROWS);
        batches.add(unloader.getRecordBatch());
      }
    }
    return batches;
  }

  private static void fill(IntVector vector, int batch) {
    vector.allocateNew(ROWS);
    for (int row = 0; row < ROWS; row++) {
      vector.set(row, batch * ROWS + row);
    }
    vector.setValueCount(ROWS);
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

  private static void verifyStream(FlightStream stream) {
    int batch = 0;
    while (stream.next()) {
      final VectorSchemaRoot root = stream.getRoot();
      assertEquals(ROWS, root.getRowCount());
      final IntVector ints = (IntVector) root.getVector("i");
      final IntVector indices = (IntVector) root.getVector("encoded");
      for (int row = 0; row < ROWS; row++) {
        assertEquals(batch * ROWS + row, ints.get(row));
        assertEquals((row + batch) % DICTIONARY.length, indices.get(row));
      }
      batch++;
    }
    assertEquals(BATCHES, batch);
    final VarCharVector dictionary =
        (VarCharVector) stream.getDictionaryProvider().lookup(ENCODING.getId()).getVector();
    for (int i = 0; i < DICTIONARY.length; i++) {
      assertEquals(DICTIONARY[i], dictionary.getObject(i).toString());
    }
  }

  /** Serves cached batches, and counts the rows that DoPut receives. */
  private final class Producer extends NoOpFlightProducer implements AutoCloseable {
    private List<ArrowRecordBatch> cached = Collections.emptyList();
    private IpcOption option;
    private DictionaryProvider.MapDictionaryProvider dictionaries;
    volatile long putRows;

    void cache(List<ArrowRecordBatch> batches, IpcOption option) {
      this.cached = batches;
      this.option = option;
      this.dictionaries = dictionaries(cacheAllocator);
    }

    @Override
    public void getStream(CallContext context, Ticket ticket, ServerStreamListener listener) {
      listener.start(SCHEMA, dictionaries, option);
      for (ArrowRecordBatch batch : cached) {
        listener.putNext(batch, null);
      }
      listener.completed();
    }

    /** Echoes the batches with the row count of each as metadata, from the cache. */
    @Override
    public void doExchange(CallContext context, FlightStream reader, ServerStreamListener writer) {
      writer.start(SCHEMA, dictionaries, option);
      for (ArrowRecordBatch batch : cached) {
        final ArrowBuf metadata = allocator.buffer(4);
        metadata.writeInt(batch.getLength());
        writer.putNext(batch, metadata);
      }
      while (reader.next()) {
        // Drain the client's stream.
      }
      writer.completed();
    }

    @Override
    public Runnable acceptPut(
        CallContext context, FlightStream flightStream, StreamListener<PutResult> ackStream) {
      return () -> {
        long rows = 0;
        while (flightStream.next()) {
          rows += flightStream.getRoot().getRowCount();
        }
        putRows = rows;
        ackStream.onCompleted();
      };
    }

    @Override
    public void close() throws Exception {
      AutoCloseables.close(cached);
      if (dictionaries != null) {
        AutoCloseables.close(dictionaries);
      }
    }
  }
}
