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
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.util.Preconditions;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorLoader;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.compression.CompressionCodec;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.message.ArrowDictionaryBatch;
import org.apache.arrow.vector.ipc.message.ArrowMessage;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.DictionaryUtility;
import org.apache.arrow.vector.util.VectorBatchAppender;

/**
 * Reads the Arrow IPC messages of a {@link MessageInput} into a {@link VectorSchemaRoot}: its
 * schema, then the dictionaries of its dictionary-encoded fields, and a record batch each time
 * {@link #loadNextBatch()} is called, decompressing them as needed.
 *
 * <p>The messages come from the input the reader is constructed with, e.g. an {@link
 * ArrowStreamMessageInput} or an {@link ArrowFileMessageInput}, which read the IPC stream and file
 * formats. An input can also be read without this reader, e.g. to pass its messages on as they are
 * to an {@link ArrowBatchWriter} (see {@link ArrowBatchWriter#writeMessage(ArrowMessage)}).
 *
 * <p>{@link ArrowReader}, the base class of readers of any source of record batches, extends this
 * class: its subclasses read their source themselves rather than through an input.
 */
public class ArrowBatchReader implements DictionaryProvider, AutoCloseable {

  /**
   * Where an {@link ArrowBatchReader} reads its messages from, e.g. the IPC stream or file format.
   * It returns messages, not bytes: it deserializes them, but does not decompress their bodies.
   */
  public interface MessageInput extends AutoCloseable {
    /**
     * Reads the schema, which comes first.
     *
     * @return The schema, in message format: dictionary-encoded fields have the type of their
     *     dictionary values.
     */
    Schema readSchema() throws IOException;

    /**
     * Reads the next message after the schema.
     *
     * @return An {@link ArrowDictionaryBatch} or an {@link ArrowRecordBatch}, as it was read
     *     (compressed or not), which the caller owns; or null at the end.
     */
    ArrowMessage readNext() throws IOException;

    @Override
    void close() throws IOException;
  }

  protected final BufferAllocator allocator;
  // Null for an ArrowReader, whose subclasses read their source themselves.
  private final MessageInput input;
  private VectorLoader loader;
  private VectorSchemaRoot root;
  protected Map<Long, Dictionary> dictionaries;
  private boolean initialized = false;
  private int loadedDictionaryCount;

  private final CompressionCodec.Factory compressionFactory;

  /**
   * A reader of the messages of the given input.
   *
   * @param input Where to read the messages. It is closed with the reader.
   * @param allocator To allocate the vectors, and the buffers of decompressed bodies.
   */
  public ArrowBatchReader(MessageInput input, BufferAllocator allocator) {
    this(input, allocator, CompressionCodec.Factory.INSTANCE);
  }

  /**
   * As {@link #ArrowBatchReader(MessageInput, BufferAllocator)}, decompressing with codecs from the
   * given factory.
   */
  public ArrowBatchReader(
      MessageInput input, BufferAllocator allocator, CompressionCodec.Factory compressionFactory) {
    this.input = Preconditions.checkNotNull(input, "input must be provided");
    this.allocator = allocator;
    this.compressionFactory = compressionFactory;
  }

  /** The constructor of {@link ArrowReader}, whose subclasses read their source themselves. */
  ArrowBatchReader(BufferAllocator allocator, CompressionCodec.Factory compressionFactory) {
    this.input = null;
    this.allocator = allocator;
    this.compressionFactory = compressionFactory;
  }

  /**
   * Returns the vector schema root. This will be loaded with new values on every call to
   * loadNextBatch.
   *
   * @return the vector schema root
   * @throws IOException if reading of schema fails
   */
  public VectorSchemaRoot getVectorSchemaRoot() throws IOException {
    ensureInitialized();
    return root;
  }

  /**
   * Returns any dictionaries that were loaded along with ArrowRecordBatches.
   *
   * @return Map of dictionaries to dictionary id, empty if no dictionaries loaded
   * @throws IOException if reading of schema fails
   */
  public Map<Long, Dictionary> getDictionaryVectors() throws IOException {
    ensureInitialized();
    return dictionaries;
  }

  /**
   * Lookup a dictionary that has been loaded using the dictionary id.
   *
   * @param id Unique identifier for a dictionary
   * @return the requested dictionary or null if not found
   */
  @Override
  public Dictionary lookup(long id) {
    if (!initialized) {
      throw new IllegalStateException("Unable to lookup until reader has been initialized");
    }

    return dictionaries.get(id);
  }

  @Override
  public Set<Long> getDictionaryIds() {
    return dictionaries.keySet();
  }

  /**
   * Load the next ArrowRecordBatch to the vector schema root if available, after loading the
   * dictionaries that come before it.
   *
   * @return true if a batch was read, false on EOS
   * @throws IOException on error
   */
  public boolean loadNextBatch() throws IOException {
    return loadNextBatch(input);
  }

  /** Loads the next record batch read from the input, and any dictionaries before it. */
  final boolean loadNextBatch(MessageInput input) throws IOException {
    prepareLoadNextBatch();
    while (true) {
      final ArrowMessage message = input.readNext();
      if (message == null) {
        // Reached EOS
        return false;
      }
      if (message instanceof ArrowDictionaryBatch) {
        loadDictionary((ArrowDictionaryBatch) message);
        loadedDictionaryCount++;
      } else if (message instanceof ArrowRecordBatch) {
        loadRecordBatch((ArrowRecordBatch) message);
        checkDictionaries();
        return true;
      } else {
        try {
          message.close();
        } catch (Exception e) {
          throw new IOException(e);
        }
        throw new IOException(
            "Expected RecordBatch or DictionaryBatch but read " + message.getClass());
      }
    }
  }

  /** When read a record batch, check whether its dictionaries are available. */
  private void checkDictionaries() throws IOException {
    // if all dictionaries are loaded, return.
    if (loadedDictionaryCount == dictionaries.size()) {
      return;
    }
    for (FieldVector vector : getVectorSchemaRoot().getFieldVectors()) {
      DictionaryEncoding encoding = vector.getField().getDictionary();
      if (encoding != null) {
        // if the dictionaries it needs is not available and the vector is not all null, something
        // was wrong.
        if (!dictionaries.containsKey(encoding.getId())
            && vector.getNullCount() < vector.getValueCount()) {
          throw new IOException("The dictionary was not available, id was:" + encoding.getId());
        }
      }
    }
  }

  /**
   * Close resources, including vector schema root and dictionary vectors, and the underlying read
   * source.
   *
   * @throws IOException on error
   */
  @Override
  public void close() throws IOException {
    close(true);
  }

  /**
   * Close resources, including vector schema root and dictionary vectors. If the flag
   * closeReadChannel is true then close the underlying read source, otherwise leave it open.
   *
   * @param closeReadSource Flag to control if closing the underlying read source
   * @throws IOException on error
   */
  public void close(boolean closeReadSource) throws IOException {
    if (initialized) {
      root.close();
      for (Dictionary dictionary : dictionaries.values()) {
        dictionary.getVector().close();
      }
    }

    if (closeReadSource) {
      closeReadSource();
    }
  }

  /**
   * Close the underlying read source: the input.
   *
   * @throws IOException on error
   */
  protected void closeReadSource() throws IOException {
    input.close();
  }

  /**
   * Read the Schema from the source, will be invoked at the beginning the initialization.
   *
   * @return the read Schema
   * @throws IOException on error
   */
  protected Schema readSchema() throws IOException {
    return input.readSchema();
  }

  /**
   * Initialize if not done previously.
   *
   * @throws IOException on error
   */
  protected void ensureInitialized() throws IOException {
    if (!initialized) {
      initialize();
      initialized = true;
    }
  }

  /** Reads the schema and initializes the vectors. */
  protected void initialize() throws IOException {
    Schema originalSchema = readSchema();
    List<Field> fields = new ArrayList<>(originalSchema.getFields().size());
    List<FieldVector> vectors = new ArrayList<>(originalSchema.getFields().size());
    Map<Long, Dictionary> dictionaries = new HashMap<>();

    // Convert fields with dictionaries to have the index type
    for (Field field : originalSchema.getFields()) {
      Field updated = DictionaryUtility.toMemoryFormat(field, allocator, dictionaries);
      fields.add(updated);
      vectors.add(updated.createVector(allocator));
    }
    Schema schema = new Schema(fields, originalSchema.getCustomMetadata());

    this.root = new VectorSchemaRoot(schema, vectors, 0);
    this.loader = new VectorLoader(root, compressionFactory);
    this.dictionaries = Collections.unmodifiableMap(dictionaries);
  }

  /**
   * Ensure the reader has been initialized and reset the VectorSchemaRoot row count to 0.
   *
   * @throws IOException on error
   */
  protected void prepareLoadNextBatch() throws IOException {
    ensureInitialized();
    root.setRowCount(0);
  }

  /**
   * Load an ArrowRecordBatch to the readers VectorSchemaRoot.
   *
   * <p>This is called with each record batch as it is read, before it is decompressed, and takes
   * ownership of it.
   *
   * @param batch the record batch to load, which this method must close
   */
  protected void loadRecordBatch(ArrowRecordBatch batch) {
    try {
      loader.load(batch);
    } finally {
      batch.close();
    }
  }

  /**
   * Load an ArrowDictionaryBatch to the readers dictionary vectors.
   *
   * @param dictionaryBatch dictionary batch to load
   */
  protected void loadDictionary(ArrowDictionaryBatch dictionaryBatch) {
    long id = dictionaryBatch.getDictionaryId();
    Dictionary dictionary = dictionaries.get(id);
    if (dictionary == null) {
      throw new IllegalArgumentException("Dictionary ID " + id + " not defined in schema");
    }
    FieldVector vector = dictionary.getVector();
    // if is deltaVector, concat it with non-delta vector with the same ID.
    if (dictionaryBatch.isDelta()) {
      try (FieldVector deltaVector = vector.getField().createVector(allocator)) {
        load(dictionaryBatch, deltaVector);
        VectorBatchAppender.batchAppend(vector, deltaVector);
      }
      return;
    }

    load(dictionaryBatch, vector);
  }

  private void load(ArrowDictionaryBatch dictionaryBatch, FieldVector vector) {
    VectorSchemaRoot root =
        new VectorSchemaRoot(
            Collections.singletonList(vector.getField()), Collections.singletonList(vector), 0);
    VectorLoader loader = new VectorLoader(root, this.compressionFactory);
    try {
      loader.load(dictionaryBatch.getDictionary());
    } finally {
      dictionaryBatch.close();
    }
  }
}
