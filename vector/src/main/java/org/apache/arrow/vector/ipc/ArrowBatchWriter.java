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
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.arrow.util.AutoCloseables;
import org.apache.arrow.util.Preconditions;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.VectorUnloader;
import org.apache.arrow.vector.compare.VectorEqualsVisitor;
import org.apache.arrow.vector.compression.CompressionCodec;
import org.apache.arrow.vector.compression.CompressionUtil;
import org.apache.arrow.vector.compression.NoCompressionCodec;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.message.ArrowDictionaryBatch;
import org.apache.arrow.vector.ipc.message.ArrowMessage;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.DictionaryUtility;
import org.apache.arrow.vector.validate.MetadataV4UnionChecker;

/**
 * Writes the Arrow IPC messages of a {@link VectorSchemaRoot}: its schema, the dictionaries of its
 * dictionary-encoded fields, and a record batch of its contents each time {@link #writeBatch()} is
 * called.
 *
 * <p>The messages go to the {@link MessageOutput} the writer is started with, e.g. Arrow Flight,
 * which sends each one as a Flight message. {@link ArrowWriter} instead writes them as an IPC
 * stream or file to a channel.
 *
 * <p>A subclass can write record batches from elsewhere than the root, e.g. batches compressed in
 * advance, by overriding {@link #writeBatch()} to call {@link #writeBatch(ArrowRecordBatch)}. A
 * subclass constructed with only a schema, and no root, can write the messages of an {@link
 * ArrowBatchReader.MessageInput} as they are, dictionaries included, with {@link
 * #writeMessage(ArrowMessage)}: e.g. those of an IPC file, without decompressing them.
 */
public class ArrowBatchWriter implements AutoCloseable {

  /**
   * Where an {@link ArrowBatchWriter} writes its messages, e.g. a transport that frames IPC
   * messages itself, such as Arrow Flight.
   *
   * <p>The output receives messages, not bytes: it serializes them itself, so it also compresses
   * their bodies, with the codec it is given. It does not take ownership of the batches it is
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
     * @param batch The dictionary batch. Its body is uncompressed if {@code codec} is not null.
     * @param option The writer's IPC options.
     * @param codec The codec to compress the body with as it is serialized (which may be for {@code
     *     NO_COMPRESSION}); null to serialize the body as it is, which may already be compressed
     *     (see {@link ArrowBatchWriter#writeMessage(ArrowMessage)}).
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
     *     (see {@link ArrowBatchWriter#writeBatch(ArrowRecordBatch)}).
     */
    void writeRecordBatch(ArrowRecordBatch batch, IpcOption option, CompressionCodec codec)
        throws IOException;
  }

  // schema with fields in message format, not memory format
  protected final Schema schema;

  protected IpcOption option;

  final CompressionCodec codec;
  // Unloads the root compressing it, for a writer that serializes its own messages (ArrowWriter).
  // The unloaders are null if the writer has no root.
  final VectorUnloader compressingUnloader;
  // Unloads the root without compressing it: an output compresses as it serializes.
  private final VectorUnloader unloader;
  private final DictionaryProvider dictionaryProvider;
  private final Set<Long> dictionaryIdsUsed = new HashSet<>();
  // Copies of the dictionaries written, to write them again if they change.
  private final Map<Long, FieldVector> previousDictionaries = new HashMap<>();

  private MessageOutput output; // null until started
  private boolean started = false;

  /**
   * Note: fields are not closed when the writer is closed.
   *
   * <p>If {@code option} requests body compression (see {@link
   * IpcOption#withCompression(CompressionUtil.CodecType)}), the codec is obtained from {@link
   * CompressionCodec.Factory#INSTANCE}, which requires a codec implementation such as the {@code
   * arrow-compression} module on the classpath; otherwise creating the writer fails. The output
   * compresses bodies with it.
   *
   * @param root the vectors to write
   * @param provider where to find the dictionaries
   * @param option IPC write options
   */
  public ArrowBatchWriter(VectorSchemaRoot root, DictionaryProvider provider, IpcOption option) {
    this(root, provider, option, CompressionUtil.defaultFactory(option.codecType));
  }

  /**
   * As {@link #ArrowBatchWriter(VectorSchemaRoot, DictionaryProvider, IpcOption)}, creating the
   * codec of {@code option} with the given factory.
   */
  public ArrowBatchWriter(
      VectorSchemaRoot root,
      DictionaryProvider provider,
      IpcOption option,
      CompressionCodec.Factory compressionFactory) {
    this(root, provider, option, compressionFactory, option.codecType, option.compressionLevel);
  }

  /**
   * A writer without a root, for a subclass that writes messages it gets elsewhere, as they are,
   * e.g. those an {@link ArrowBatchReader.MessageInput} reads: {@link #writeBatch()} must be
   * overridden to call {@link #writeMessage(ArrowMessage)} or {@link
   * #writeBatch(ArrowRecordBatch)}. It writes no dictionaries of its own, so the messages must
   * include them.
   *
   * @param messageSchema The schema, in message format (dictionary-encoded fields have the type of
   *     their dictionary values), as {@link ArrowBatchReader.MessageInput#readSchema()} returns it.
   * @param option IPC write options. Its codec is not used, since messages are written as they are.
   */
  protected ArrowBatchWriter(Schema messageSchema, IpcOption option) {
    this.option = option;
    this.dictionaryProvider = null;
    this.codec = NoCompressionCodec.INSTANCE;
    this.compressingUnloader = null;
    this.unloader = null;
    MetadataV4UnionChecker.checkForUnion(
        messageSchema.getFields().iterator(), option.metadataVersion);
    this.schema = messageSchema;
  }

  /**
   * The constructor of {@link ArrowWriter}, which may be given a codec and level explicitly: they
   * are combined with {@code option} (see {@link #withExplicitCompression}).
   */
  ArrowBatchWriter(
      VectorSchemaRoot root,
      DictionaryProvider provider,
      IpcOption option,
      CompressionCodec.Factory compressionFactory,
      CompressionUtil.CodecType codecType,
      Optional<Integer> compressionLevel) {
    this.option = withExplicitCompression(option, codecType, compressionLevel);
    this.dictionaryProvider = provider;
    this.codec = CompressionUtil.createCodec(compressionFactory, this.option);
    this.compressingUnloader =
        new VectorUnloader(root, /*includeNullCount*/ true, codec, /*alignBuffers*/ true);
    this.unloader =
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
   * Starts writing to the given output, beginning with the schema.
   *
   * @param output Where to write the messages, for as long as the writer is used.
   * @throws IllegalStateException if the writer has already been started.
   */
  public void start(MessageOutput output) throws IOException {
    Preconditions.checkNotNull(output, "output must be provided");
    if (started) {
      throw new IllegalStateException("The writer has already been started");
    }
    this.output = output;
    ensureStarted();
  }

  /**
   * Writes the record batch currently loaded in this instance's VectorSchemaRoot, after any
   * dictionaries not written yet.
   *
   * @throws IllegalStateException if the writer has not been started, or has no root.
   */
  public void writeBatch() throws IOException {
    if (unloader == null) {
      throw new IllegalStateException(
          "This writer has no root: its subclass must override writeBatch() to write messages");
    }
    ensureStarted();
    ensureDictionariesWritten(dictionaryProvider, dictionaryIdsUsed);
    writeRootBatch();
  }

  /**
   * Writes the given record batch as it is, rather than the contents of this instance's
   * VectorSchemaRoot, after any dictionaries not written yet, as {@link #writeBatch()} does.
   *
   * <p>A subclass can override {@link #writeBatch()} to write batches it gets elsewhere, e.g.
   * batches compressed in advance, or read from an IPC stream without being decompressed (see
   * {@link #writeMessage(ArrowMessage)}). The body is not compressed with this writer's codec: a
   * compressed batch keeps its own codec, as in Arrow IPC each record batch says how it is
   * compressed.
   *
   * @param batch The batch, which must match the schema (dictionary-encoded fields as their
   *     indices). The caller keeps ownership of it.
   */
  protected void writeBatch(ArrowRecordBatch batch) throws IOException {
    ensureStarted();
    ensureDictionariesWritten(dictionaryProvider, dictionaryIdsUsed);
    writeBatchAsIs(batch);
  }

  /**
   * Writes the given message as it is: a record batch as {@link #writeBatch(ArrowRecordBatch)}
   * does, or a dictionary batch, which keeps its own codec. Together with an {@link
   * ArrowBatchReader.MessageInput}, it passes the messages of e.g. an IPC file on without
   * decompressing them, dictionaries included.
   *
   * @param message An {@link ArrowRecordBatch} or {@link ArrowDictionaryBatch} matching the schema.
   *     The caller keeps ownership of it.
   */
  protected void writeMessage(ArrowMessage message) throws IOException {
    if (message instanceof ArrowRecordBatch) {
      writeBatch((ArrowRecordBatch) message);
    } else if (message instanceof ArrowDictionaryBatch) {
      ensureStarted();
      writeDictionaryAsIs((ArrowDictionaryBatch) message);
    } else {
      throw new IllegalArgumentException("Not a record or dictionary batch: " + message);
    }
  }

  /**
   * Writes the dictionaries used by the schema that have not been written yet, or have changed
   * since: they are written before the first record batch, and before any record batch after they
   * change. ({@link ArrowFileWriter} writes them only once.)
   */
  protected void ensureDictionariesWritten(DictionaryProvider provider, Set<Long> dictionaryIdsUsed)
      throws IOException {
    // write out any dictionaries that have changes
    for (long id : dictionaryIdsUsed) {
      Dictionary dictionary = provider.lookup(id);
      FieldVector vector = dictionary.getVector();
      if (previousDictionaries.containsKey(id)
          && VectorEqualsVisitor.vectorEquals(vector, previousDictionaries.get(id))) {
        // Dictionary was previously written and hasn't changed
        continue;
      }
      writeDictionaryBatch(dictionary);
      // Store a copy of the vector in case it is later mutated
      if (previousDictionaries.containsKey(id)) {
        previousDictionaries.get(id).close();
      }
      previousDictionaries.put(id, copyVector(vector));
    }
  }

  private static FieldVector copyVector(FieldVector source) {
    FieldVector copy = source.getField().createVector(source.getAllocator());
    copy.allocateNew();
    for (int i = 0; i < source.getValueCount(); i++) {
      copy.copyFromSafe(i, i, source);
    }
    copy.setValueCount(source.getValueCount());
    return copy;
  }

  protected void writeDictionaryBatch(Dictionary dictionary) throws IOException {
    FieldVector vector = dictionary.getVector();
    long id = dictionary.getEncoding().getId();
    int count = vector.getValueCount();
    VectorSchemaRoot dictRoot =
        new VectorSchemaRoot(
            Collections.singletonList(vector.getField()), Collections.singletonList(vector), count);
    VectorUnloader unloader =
        new VectorUnloader(
            dictRoot, /*includeNullCount*/ true, dictionaryUnloadCodec(), /*alignBuffers*/ true);
    ArrowRecordBatch batch = unloader.getRecordBatch();
    ArrowDictionaryBatch dictionaryBatch = new ArrowDictionaryBatch(id, batch, false);
    try {
      writeDictionaryMessage(dictionaryBatch);
    } finally {
      try {
        dictionaryBatch.close();
      } catch (Exception e) {
        throw new RuntimeException("Error occurred while closing dictionary.", e);
      }
    }
  }

  /** Frees the copies of the dictionaries written. Fields are not closed. */
  @Override
  public void close() {
    try {
      AutoCloseables.close(previousDictionaries.values());
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  // ---- Where the messages go. ArrowWriter overrides these to serialize them to its channel. ----

  final void ensureStarted() throws IOException {
    if (!started) {
      startMessages();
      started = true;
    }
  }

  /** Writes the schema. */
  void startMessages() throws IOException {
    if (output == null) {
      throw new IllegalStateException("The writer must be started with start(MessageOutput)");
    }
    output.writeSchema(schema, option);
  }

  /** Writes the root's contents. */
  void writeRootBatch() throws IOException {
    try (ArrowRecordBatch batch = unloader.getRecordBatch()) {
      output.writeRecordBatch(batch, option, codec);
    }
  }

  /** Writes a dictionary batch given by the application, as it is. */
  void writeDictionaryAsIs(ArrowDictionaryBatch batch) throws IOException {
    output.writeDictionaryBatch(batch, option, /*codec*/ null);
  }

  /** Writes a batch given by the application, as it is. */
  void writeBatchAsIs(ArrowRecordBatch batch) throws IOException {
    output.writeRecordBatch(batch, option, /*codec*/ null);
  }

  /** The codec dictionaries are unloaded with: none, as the output compresses them. */
  CompressionCodec dictionaryUnloadCodec() {
    return null;
  }

  /** Writes a dictionary batch, unloaded with {@link #dictionaryUnloadCodec()}. */
  void writeDictionaryMessage(ArrowDictionaryBatch batch) throws IOException {
    output.writeDictionaryBatch(batch, option, codec);
  }
}
