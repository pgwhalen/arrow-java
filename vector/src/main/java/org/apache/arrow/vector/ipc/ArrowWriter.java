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
package org.apache.arrow.vector.ipc;

import java.io.IOException;
import java.nio.channels.WritableByteChannel;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.VectorUnloader;
import org.apache.arrow.vector.compression.CompressionCodec;
import org.apache.arrow.vector.compression.CompressionUtil;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.message.ArrowBlock;
import org.apache.arrow.vector.ipc.message.ArrowDictionaryBatch;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.DictionaryUtility;
import org.apache.arrow.vector.validate.MetadataV4UnionChecker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Abstract base class for implementing Arrow writers for IPC over a WriteChannel.
 *
 * <p>A writer's messages can instead be directed to a {@link MessageSink}, e.g. by Arrow Flight,
 * which sends each message as a Flight message: see {@link #setMessageSink(MessageSink)}.
 */
public abstract class ArrowWriter implements AutoCloseable {

  /**
   * Receives the IPC messages of an {@link ArrowWriter} in place of its channel, e.g. to send them
   * over a transport that frames IPC messages itself, such as Arrow Flight.
   *
   * <p>The sink receives only messages: no stream or file framing (e.g. the end-of-stream marker or
   * the file footer) is written for it. It does not take ownership of the batches it is given: they
   * are closed once the method returns, so it must retain any buffer it keeps.
   */
  public interface MessageSink {
    /**
     * Writes the schema message.
     *
     * @param schema The schema, in message format: dictionary-encoded fields have the type of their
     *     dictionary values.
     * @param option The writer's IPC options.
     */
    void writeSchema(Schema schema, IpcOption option) throws IOException;

    /**
     * Writes a dictionary batch.
     *
     * @param batch The dictionary batch. Its body is uncompressed if {@code codec} compresses.
     * @param option The writer's IPC options.
     * @param codec Compresses the body as it is written; null (or a codec for {@code
     *     NO_COMPRESSION}) to write the body as it is.
     */
    void writeDictionaryBatch(ArrowDictionaryBatch batch, IpcOption option, CompressionCodec codec)
        throws IOException;

    /**
     * Writes a record batch.
     *
     * @param batch The record batch. Its body is uncompressed if {@code codec} compresses;
     *     otherwise it is written as it is, and may already be compressed (e.g. a batch given to
     *     {@link ArrowWriter#writeBatch(ArrowRecordBatch)}).
     * @param option The writer's IPC options.
     * @param codec Compresses the body as it is written; null (or a codec for {@code
     *     NO_COMPRESSION}) to write the body as it is.
     */
    void writeRecordBatch(ArrowRecordBatch batch, IpcOption option, CompressionCodec codec)
        throws IOException;
  }

  protected static final Logger LOGGER = LoggerFactory.getLogger(ArrowWriter.class);

  // schema with fields in message format, not memory format
  protected final Schema schema;
  protected final WriteChannel out;

  private final VectorUnloader unloader;
  // Unloads the root without compressing it, for a sink, which compresses as it writes.
  private final VectorUnloader sinkUnloader;
  private MessageSink sink; // null: messages are written to `out`
  private final DictionaryProvider dictionaryProvider;
  private final Set<Long> dictionaryIdsUsed = new HashSet<>();

  private boolean started = false;
  private boolean ended = false;

  private final CompressionCodec codec;

  protected IpcOption option;

  protected ArrowWriter(
      VectorSchemaRoot root, DictionaryProvider provider, WritableByteChannel out) {
    this(root, provider, out, IpcOption.DEFAULT);
  }

  /**
   * Note: fields are not closed when the writer is closed.
   *
   * <p>If {@code option} requests body compression (see {@link
   * IpcOption#withCompression(CompressionUtil.CodecType)}), the codec is obtained from {@link
   * CompressionCodec.Factory#INSTANCE}, which requires a codec implementation such as the {@code
   * arrow-compression} module on the classpath; otherwise creating the writer fails.
   *
   * @param root the vectors to write to the output
   * @param provider where to find the dictionaries
   * @param out the output where to write
   * @param option IPC write options
   */
  protected ArrowWriter(
      VectorSchemaRoot root,
      DictionaryProvider provider,
      WritableByteChannel out,
      IpcOption option) {
    this(
        root,
        provider,
        out,
        option,
        CompressionUtil.defaultFactory(option.codecType),
        option.codecType,
        option.compressionLevel);
  }

  /**
   * Note: fields are not closed when the writer is closed.
   *
   * <p>The codec and level are combined with {@code option} into the options this writer uses (see
   * {@link #withExplicitCompression}), and the codec is created with {@code compressionFactory}.
   *
   * @param root the vectors to write to the output
   * @param provider where to find the dictionaries
   * @param out the output where to write
   * @param option IPC write options
   * @param compressionFactory Compression codec factory
   * @param codecType Compression codec
   * @param compressionLevel Compression level
   * @throws IllegalArgumentException if {@code option} requests compression with a codec other than
   *     {@code codecType}, or with a level other than a present {@code compressionLevel}
   */
  protected ArrowWriter(
      VectorSchemaRoot root,
      DictionaryProvider provider,
      WritableByteChannel out,
      IpcOption option,
      CompressionCodec.Factory compressionFactory,
      CompressionUtil.CodecType codecType,
      Optional<Integer> compressionLevel) {
    this.out = new WriteChannel(out);
    this.option = withExplicitCompression(option, codecType, compressionLevel);
    this.dictionaryProvider = provider;
    this.codec = CompressionUtil.createCodec(compressionFactory, this.option);
    this.unloader =
        new VectorUnloader(root, /*includeNullCount*/ true, codec, /*alignBuffers*/ true);
    this.sinkUnloader =
        new VectorUnloader(root, /*includeNullCount*/ true, /*codec*/ null, /*alignBuffers*/ true);

    List<Field> fields = new ArrayList<>(root.getSchema().getFields().size());

    MetadataV4UnionChecker.checkForUnion(
        root.getSchema().getFields().iterator(), this.option.metadataVersion);
    // Convert fields with dictionaries to have dictionary type
    for (Field field : root.getSchema().getFields()) {
      fields.add(DictionaryUtility.toMessageFormat(field, provider, dictionaryIdsUsed));
    }

    this.schema = new Schema(fields, root.getSchema().getCustomMetadata());
  }

  /**
   * The options a writer uses: {@code option} with the explicitly passed codec and level, so that
   * the option is the single source of truth.
   *
   * <ul>
   *   <li>If the option does not request compression, the explicit codec and level apply, and any
   *       level of the option is ignored: it was not meant for the explicit codec.
   *   <li>Otherwise the explicit codec must be the option's. The explicit level applies if present,
   *       else the option's; two different levels conflict.
   *   <li>The level is passed to the factory as is, as these constructors did before {@link
   *       IpcOption} carried compression.
   * </ul>
   */
  private static IpcOption withExplicitCompression(
      IpcOption option, CompressionUtil.CodecType codecType, Optional<Integer> compressionLevel) {
    final boolean optionCompresses = option.codecType != CompressionUtil.CodecType.NO_COMPRESSION;
    final boolean levelsConflict =
        compressionLevel.isPresent()
            && option.compressionLevel.isPresent()
            && !compressionLevel.equals(option.compressionLevel);
    if (optionCompresses && (option.codecType != codecType || levelsConflict)) {
      throw new IllegalArgumentException(
          "IpcOption requests compression with codec "
              + option.codecType
              + " and level "
              + option.compressionLevel.map(String::valueOf).orElse("default")
              + ", which conflicts with the explicitly passed codec "
              + codecType
              + " and level "
              + compressionLevel.map(String::valueOf).orElse("default"));
    }
    final Optional<Integer> level =
        compressionLevel.isPresent() || !optionCompresses
            ? compressionLevel
            : option.compressionLevel;
    return level.isPresent()
        ? option.withCompression(codecType, level.get())
        : option.withCompression(codecType);
  }

  public void start() throws IOException {
    ensureStarted();
  }

  /**
   * Directs this writer's messages to the given sink instead of its channel, which is then never
   * written to (though {@link #close()} still closes it).
   *
   * <p>With a sink, bodies are not compressed by this writer: the sink is given each uncompressed
   * body with the codec to compress it with as it writes it.
   *
   * @param sink The sink, or null to write to the channel again.
   * @throws IllegalStateException if the writer has already started.
   */
  public void setMessageSink(MessageSink sink) {
    if (started) {
      throw new IllegalStateException("The writer has already started writing to its output");
    }
    this.sink = sink;
  }

  /** Writes the record batch currently loaded in this instance's VectorSchemaRoot. */
  public void writeBatch() throws IOException {
    ensureStarted();
    ensureDictionariesWritten(dictionaryProvider, dictionaryIdsUsed);
    if (sink == null) {
      try (ArrowRecordBatch batch = unloader.getRecordBatch()) {
        writeRecordBatch(batch);
      }
    } else {
      try (ArrowRecordBatch batch = sinkUnloader.getRecordBatch()) {
        sink.writeRecordBatch(batch, option, codec);
      }
    }
  }

  /**
   * Writes the given record batch as it is, rather than the contents of this instance's
   * VectorSchemaRoot, after the schema and dictionaries as {@link #writeBatch()} does.
   *
   * <p>A subclass can override {@link #writeBatch()} to write batches it gets elsewhere, e.g.
   * batches compressed in advance, or read from an IPC stream without being decompressed. The body
   * is not compressed with this writer's codec: a compressed batch keeps its own codec, as in Arrow
   * IPC each record batch says how it is compressed.
   *
   * @param batch The batch, which must match the schema (dictionary-encoded fields as their
   *     indices). The caller keeps ownership of it.
   */
  protected void writeBatch(ArrowRecordBatch batch) throws IOException {
    ensureStarted();
    ensureDictionariesWritten(dictionaryProvider, dictionaryIdsUsed);
    if (sink == null) {
      writeRecordBatch(batch);
    } else {
      sink.writeRecordBatch(batch, option, /*codec*/ null);
    }
  }

  protected void writeDictionaryBatch(Dictionary dictionary) throws IOException {
    FieldVector vector = dictionary.getVector();
    long id = dictionary.getEncoding().getId();
    int count = vector.getValueCount();
    VectorSchemaRoot dictRoot =
        new VectorSchemaRoot(
            Collections.singletonList(vector.getField()), Collections.singletonList(vector), count);
    // A sink compresses the body as it writes it.
    VectorUnloader unloader =
        new VectorUnloader(
            dictRoot,
            /*includeNullCount*/ true,
            sink == null ? this.codec : null,
            /*alignBuffers*/ true);
    ArrowRecordBatch batch = unloader.getRecordBatch();
    ArrowDictionaryBatch dictionaryBatch = new ArrowDictionaryBatch(id, batch, false);
    try {
      if (sink == null) {
        writeDictionaryBatch(dictionaryBatch);
      } else {
        sink.writeDictionaryBatch(dictionaryBatch, option, codec);
      }
    } finally {
      try {
        dictionaryBatch.close();
      } catch (Exception e) {
        throw new RuntimeException("Error occurred while closing dictionary.", e);
      }
    }
  }

  protected ArrowBlock writeDictionaryBatch(ArrowDictionaryBatch batch) throws IOException {
    ArrowBlock block = MessageSerializer.serialize(out, batch, option);
    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(
          "DictionaryRecordBatch at {}, metadata: {}, body: {}",
          block.getOffset(),
          block.getMetadataLength(),
          block.getBodyLength());
    }
    return block;
  }

  protected ArrowBlock writeRecordBatch(ArrowRecordBatch batch) throws IOException {
    ArrowBlock block = MessageSerializer.serialize(out, batch, option);
    if (LOGGER.isDebugEnabled()) {
      LOGGER.debug(
          "RecordBatch at {}, metadata: {}, body: {}",
          block.getOffset(),
          block.getMetadataLength(),
          block.getBodyLength());
    }
    return block;
  }

  public void end() throws IOException {
    ensureStarted();
    ensureEnded();
  }

  public long bytesWritten() {
    return out.getCurrentPosition();
  }

  private void ensureStarted() throws IOException {
    if (!started) {
      started = true;
      if (sink != null) {
        sink.writeSchema(schema, option);
        return;
      }
      startInternal(out);
      // write the schema - for file formats this is duplicated in the footer, but matches
      // the streaming format
      MessageSerializer.serialize(out, schema, option);
    }
  }

  /**
   * Write dictionaries after schema and before recordBatches, dictionaries won't be written if
   * empty stream (only has schema data in IPC).
   */
  protected abstract void ensureDictionariesWritten(
      DictionaryProvider provider, Set<Long> dictionaryIdsUsed) throws IOException;

  private void ensureEnded() throws IOException {
    if (!ended) {
      ended = true;
      if (sink == null) {
        endInternal(out);
      }
    }
  }

  protected void startInternal(WriteChannel out) throws IOException {}

  protected void endInternal(WriteChannel out) throws IOException {}

  @Override
  public void close() {
    try {
      end();
      out.close();
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }
}
