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
import org.apache.arrow.util.Preconditions;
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
 * <p>A writer is constructed either with a channel, to which it writes an IPC stream or file, or
 * without one, in which case it is started with a {@link MessageOutput} that its messages are
 * written to, e.g. by Arrow Flight, which sends each message as a Flight message: see {@link
 * #start(MessageOutput)}.
 */
public abstract class ArrowWriter implements AutoCloseable {

  /**
   * Where a writer constructed without a channel writes its IPC messages, e.g. a transport that
   * frames IPC messages itself, such as Arrow Flight.
   *
   * <p>The output receives messages, not bytes: it serializes them itself, so it also compresses
   * their bodies, with the codec it is given. No stream or file framing (e.g. the end-of-stream
   * marker or the file footer) is written to it. It does not take ownership of the batches it is
   * given: they are closed once the method returns, so it must retain any buffer it keeps.
   */
  public interface MessageOutput {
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
     * @param batch The dictionary batch, uncompressed.
     * @param option The writer's IPC options.
     * @param codec The codec to compress the body with as it is serialized (which may be for {@code
     *     NO_COMPRESSION}).
     */
    void writeDictionaryBatch(ArrowDictionaryBatch batch, IpcOption option, CompressionCodec codec)
        throws IOException;

    /**
     * Writes a record batch.
     *
     * @param batch The record batch. Its body is uncompressed if {@code codec} is not null.
     * @param option The writer's IPC options.
     * @param codec The codec to compress the body with as it is serialized (which may be for {@code
     *     NO_COMPRESSION}); null to serialize the body as it is, which may already be compressed
     *     (see {@link ArrowWriter#writeBatch(ArrowRecordBatch)}).
     */
    void writeRecordBatch(ArrowRecordBatch batch, IpcOption option, CompressionCodec codec)
        throws IOException;

    /**
     * The number of bytes this output has written so far, for {@link ArrowWriter#bytesWritten()}.
     * What a byte is depends on the output: e.g. Flight counts the bytes of the Flight messages it
     * has serialized.
     */
    long bytesWritten();
  }

  protected static final Logger LOGGER = LoggerFactory.getLogger(ArrowWriter.class);

  // schema with fields in message format, not memory format
  protected final Schema schema;
  // Null if the writer was constructed without a channel: it then writes to `output`.
  protected final WriteChannel out;
  // Null if the writer has a channel, or until it is started.
  private MessageOutput output;

  // Unloads the root for the channel, compressing it.
  private final VectorUnloader unloader;
  // Unloads the root for an output, without compressing it: the output compresses as it serializes.
  private final VectorUnloader outputUnloader;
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
   * A writer without a channel, which is started with {@link #start(MessageOutput)} and writes its
   * messages to that output. Note: fields are not closed when the writer is closed.
   *
   * <p>The codec is obtained as by {@link #ArrowWriter(VectorSchemaRoot, DictionaryProvider,
   * WritableByteChannel, IpcOption)}, and given to the output, which compresses bodies with it.
   *
   * @param root the vectors to write to the output
   * @param provider where to find the dictionaries
   * @param option IPC write options
   */
  protected ArrowWriter(VectorSchemaRoot root, DictionaryProvider provider, IpcOption option) {
    this(root, provider, option, CompressionUtil.defaultFactory(option.codecType));
  }

  /**
   * As {@link #ArrowWriter(VectorSchemaRoot, DictionaryProvider, IpcOption)}, creating the codec of
   * {@code option} with the given factory.
   */
  protected ArrowWriter(
      VectorSchemaRoot root,
      DictionaryProvider provider,
      IpcOption option,
      CompressionCodec.Factory compressionFactory) {
    this(
        root,
        provider,
        /* out */ (WriteChannel) null,
        option,
        compressionFactory,
        option.codecType,
        option.compressionLevel);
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
    this(
        root,
        provider,
        new WriteChannel(Preconditions.checkNotNull(out, "out must be provided")),
        option,
        compressionFactory,
        codecType,
        compressionLevel);
  }

  private ArrowWriter(
      VectorSchemaRoot root,
      DictionaryProvider provider,
      WriteChannel out,
      IpcOption option,
      CompressionCodec.Factory compressionFactory,
      CompressionUtil.CodecType codecType,
      Optional<Integer> compressionLevel) {
    this.out = out;
    this.option = withExplicitCompression(option, codecType, compressionLevel);
    this.dictionaryProvider = provider;
    this.codec = CompressionUtil.createCodec(compressionFactory, this.option);
    this.unloader =
        new VectorUnloader(root, /*includeNullCount*/ true, codec, /*alignBuffers*/ true);
    this.outputUnloader =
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

  /**
   * Writes the schema (and, for the file format, the magic number) to the channel.
   *
   * @throws IllegalStateException if the writer was constructed without a channel, and has not been
   *     started with {@link #start(MessageOutput)}.
   */
  public void start() throws IOException {
    ensureStarted();
  }

  /**
   * Starts a writer constructed without a channel: it writes its messages to the given output,
   * starting with the schema, for as long as it is used.
   *
   * @param output Where to write the messages.
   * @throws IllegalStateException if the writer has a channel, or has already been started.
   */
  public void start(MessageOutput output) throws IOException {
    Preconditions.checkNotNull(output, "output must be provided");
    if (out != null) {
      throw new IllegalStateException("This writer writes to the channel it was constructed with");
    }
    if (this.output != null) {
      throw new IllegalStateException("This writer has already been started");
    }
    this.output = output;
    ensureStarted();
  }

  /** Writes the record batch currently loaded in this instance's VectorSchemaRoot. */
  public void writeBatch() throws IOException {
    ensureStarted();
    ensureDictionariesWritten(dictionaryProvider, dictionaryIdsUsed);
    if (out != null) {
      try (ArrowRecordBatch batch = unloader.getRecordBatch()) {
        writeRecordBatch(batch);
      }
    } else {
      try (ArrowRecordBatch batch = outputUnloader.getRecordBatch()) {
        output.writeRecordBatch(batch, option, codec);
      }
    }
  }

  /**
   * Writes the given record batch as it is, rather than the contents of this instance's
   * VectorSchemaRoot, after the schema and dictionaries as {@link #writeBatch()} does.
   *
   * <p>A subclass can override {@link #writeBatch()} to write batches it gets elsewhere, e.g.
   * batches compressed in advance, or read from an IPC stream without being decompressed (see
   * {@link ArrowReader#loadRecordBatch(ArrowRecordBatch)}). The body is not compressed with this
   * writer's codec: a compressed batch keeps its own codec, as in Arrow IPC each record batch says
   * how it is compressed.
   *
   * @param batch The batch, which must match the schema (dictionary-encoded fields as their
   *     indices). The caller keeps ownership of it.
   */
  protected void writeBatch(ArrowRecordBatch batch) throws IOException {
    ensureStarted();
    ensureDictionariesWritten(dictionaryProvider, dictionaryIdsUsed);
    if (out != null) {
      writeRecordBatch(batch);
    } else {
      output.writeRecordBatch(batch, option, /*codec*/ null);
    }
  }

  protected void writeDictionaryBatch(Dictionary dictionary) throws IOException {
    FieldVector vector = dictionary.getVector();
    long id = dictionary.getEncoding().getId();
    int count = vector.getValueCount();
    VectorSchemaRoot dictRoot =
        new VectorSchemaRoot(
            Collections.singletonList(vector.getField()), Collections.singletonList(vector), count);
    // An output compresses the body as it serializes it.
    VectorUnloader unloader =
        new VectorUnloader(
            dictRoot,
            /*includeNullCount*/ true,
            out != null ? this.codec : null,
            /*alignBuffers*/ true);
    ArrowRecordBatch batch = unloader.getRecordBatch();
    ArrowDictionaryBatch dictionaryBatch = new ArrowDictionaryBatch(id, batch, false);
    try {
      if (out != null) {
        writeDictionaryBatch(dictionaryBatch);
      } else {
        output.writeDictionaryBatch(dictionaryBatch, option, codec);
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

  /**
   * Writes the end of the stream (or the file footer) to the channel. A writer without a channel
   * writes nothing: its output has no framing.
   */
  public void end() throws IOException {
    if (out == null) {
      ended = true;
      return;
    }
    ensureStarted();
    ensureEnded();
  }

  /**
   * The number of bytes written so far: to the channel, or, for a writer constructed without one,
   * as counted by its output (zero until it is started).
   */
  public long bytesWritten() {
    if (out != null) {
      return out.getCurrentPosition();
    }
    return output == null ? 0 : output.bytesWritten();
  }

  private void ensureStarted() throws IOException {
    if (!started) {
      if (out == null) {
        if (output == null) {
          throw new IllegalStateException(
              "A writer constructed without a channel must be started with start(MessageOutput)");
        }
        started = true;
        output.writeSchema(schema, option);
        return;
      }
      started = true;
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
      endInternal(out);
    }
  }

  protected void startInternal(WriteChannel out) throws IOException {}

  protected void endInternal(WriteChannel out) throws IOException {}

  @Override
  public void close() {
    try {
      end();
      if (out != null) {
        out.close();
      }
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }
}
