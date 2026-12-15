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
import java.nio.channels.SeekableByteChannel;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.util.VisibleForTesting;
import org.apache.arrow.vector.compression.CompressionCodec;
import org.apache.arrow.vector.ipc.message.ArrowBlock;
import org.apache.arrow.vector.ipc.message.ArrowDictionaryBatch;
import org.apache.arrow.vector.ipc.message.ArrowFooter;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.types.pojo.Schema;

/**
 * An implementation of {@link ArrowReader} that reads the standard arrow binary file format: it
 * loads the messages of an {@link ArrowFileMessageInput}, in order or by block.
 */
public class ArrowFileReader extends ArrowReader {

  // Reads the file's messages; this reader loads them.
  private final ArrowFileMessageInput input;
  private int currentDictionaryBatch = 0;
  private int currentRecordBatch = 0;

  public ArrowFileReader(
      SeekableReadChannel in,
      BufferAllocator allocator,
      CompressionCodec.Factory compressionFactory) {
    super(allocator, compressionFactory);
    this.input = new ArrowFileMessageInput(in, allocator);
  }

  public ArrowFileReader(
      SeekableByteChannel in,
      BufferAllocator allocator,
      CompressionCodec.Factory compressionFactory) {
    this(new SeekableReadChannel(in), allocator, compressionFactory);
  }

  public ArrowFileReader(SeekableReadChannel in, BufferAllocator allocator) {
    this(in, allocator, CompressionCodec.Factory.INSTANCE);
  }

  public ArrowFileReader(SeekableByteChannel in, BufferAllocator allocator) {
    this(new SeekableReadChannel(in), allocator);
  }

  @Override
  public long bytesRead() {
    return input.bytesRead();
  }

  @Override
  protected void closeReadSource() throws IOException {
    input.close();
  }

  @Override
  protected Schema readSchema() throws IOException {
    return input.readSchema();
  }

  @Override
  public void initialize() throws IOException {
    super.initialize();

    // empty stream, has no dictionaries in IPC.
    if (input.footer().getRecordBatches().size() == 0) {
      return;
    }
    // Read and load all dictionaries from schema
    for (int i = 0; i < dictionaries.size(); i++) {
      ArrowDictionaryBatch dictionaryBatch = readDictionary();
      loadDictionary(dictionaryBatch);
    }
  }

  /** Get custom metadata. */
  public Map<String, String> getMetaData() {
    final ArrowFooter footer = input.footerIfRead();
    if (footer != null) {
      return footer.getMetaData();
    }
    return new HashMap<>();
  }

  /**
   * Read a dictionary batch from the source, will be invoked after the schema has been read and
   * called N times, where N is the number of dictionaries indicated by the schema Fields.
   *
   * @return the read ArrowDictionaryBatch
   * @throws IOException on error
   */
  public ArrowDictionaryBatch readDictionary() throws IOException {
    final ArrowFooter footer = input.footer();
    if (currentDictionaryBatch >= footer.getDictionaries().size()) {
      throw new IOException(
          "Requested more dictionaries than defined in footer: " + currentDictionaryBatch);
    }
    ArrowBlock block = footer.getDictionaries().get(currentDictionaryBatch++);
    return input.readDictionaryBatch(block);
  }

  /** Returns true if a batch was read, false if no more batches. */
  @Override
  public boolean loadNextBatch() throws IOException {
    prepareLoadNextBatch();

    final List<ArrowBlock> blocks = input.footer().getRecordBatches();
    if (currentRecordBatch < blocks.size()) {
      ArrowBlock block = blocks.get(currentRecordBatch++);
      ArrowRecordBatch batch = input.readRecordBatch(block);
      loadRecordBatch(batch);
      return true;
    } else {
      return false;
    }
  }

  public List<ArrowBlock> getDictionaryBlocks() throws IOException {
    ensureInitialized();
    return input.footer().getDictionaries();
  }

  /** Returns the {@link ArrowBlock} metadata from the file. */
  public List<ArrowBlock> getRecordBlocks() throws IOException {
    ensureInitialized();
    return input.footer().getRecordBatches();
  }

  /** Loads record batch for the given block. */
  public boolean loadRecordBatch(ArrowBlock block) throws IOException {
    ensureInitialized();
    int blockIndex = input.footer().getRecordBatches().indexOf(block);
    if (blockIndex == -1) {
      throw new IllegalArgumentException("Arrow block does not exist in record batches: " + block);
    }
    currentRecordBatch = blockIndex;
    return loadNextBatch();
  }

  @VisibleForTesting
  ArrowFooter getFooter() {
    return input.footerIfRead();
  }
}
