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
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.compression.CompressionCodec;
import org.apache.arrow.vector.types.pojo.Schema;

/**
 * Abstract class to read Schema and ArrowRecordBatches: the base class of readers of any source of
 * record batches, which read their source themselves, e.g. the IPC stream and file formats ({@link
 * ArrowStreamReader}, {@link ArrowFileReader}) or the C Data Interface.
 *
 * <p>It loads what its subclass reads into its root and dictionaries as an {@link ArrowBatchReader}
 * does. A reader of IPC messages from any {@link ArrowBatchReader.MessageInput} is an {@link
 * ArrowBatchReader}.
 */
public abstract class ArrowReader extends ArrowBatchReader {

  protected ArrowReader(BufferAllocator allocator) {
    this(allocator, CompressionCodec.Factory.INSTANCE);
  }

  protected ArrowReader(BufferAllocator allocator, CompressionCodec.Factory compressionFactory) {
    super(allocator, compressionFactory);
  }

  /**
   * Load the next ArrowRecordBatch to the vector schema root if available.
   *
   * @return true if a batch was read, false on EOS
   * @throws IOException on error
   */
  @Override
  public abstract boolean loadNextBatch() throws IOException;

  /**
   * Return the number of bytes read from the ReadChannel.
   *
   * @return number of bytes read
   */
  public abstract long bytesRead();

  /**
   * Close the underlying read source.
   *
   * @throws IOException on error
   */
  @Override
  protected abstract void closeReadSource() throws IOException;

  /**
   * Read the Schema from the source, will be invoked at the beginning the initialization.
   *
   * @return the read Schema
   * @throws IOException on error
   */
  @Override
  protected abstract Schema readSchema() throws IOException;
}
