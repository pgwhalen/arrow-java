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
import java.io.InputStream;
import java.nio.channels.Channels;
import java.nio.channels.ReadableByteChannel;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.compression.CompressionCodec;
import org.apache.arrow.vector.ipc.message.MessageChannelReader;
import org.apache.arrow.vector.types.pojo.Schema;

/**
 * This class reads from an input stream and produces ArrowRecordBatches: an {@link ArrowReader}
 * that loads the messages of an {@link ArrowStreamMessageInput}.
 */
public class ArrowStreamReader extends ArrowReader {

  // Reads the stream's messages; this reader loads them.
  private final ArrowStreamMessageInput input;

  /**
   * Constructs a streaming reader using a MessageChannelReader. Non-blocking.
   *
   * @param messageReader reader used to get messages from a ReadChannel
   * @param allocator to allocate new buffers
   * @param compressionFactory the factory to create compression codec.
   */
  public ArrowStreamReader(
      MessageChannelReader messageReader,
      BufferAllocator allocator,
      CompressionCodec.Factory compressionFactory) {
    super(allocator, compressionFactory);
    this.input = new ArrowStreamMessageInput(messageReader, allocator);
  }

  /**
   * Constructs a streaming reader using a MessageChannelReader. Non-blocking.
   *
   * @param messageReader reader used to get messages from a ReadChannel
   * @param allocator to allocate new buffers
   */
  public ArrowStreamReader(MessageChannelReader messageReader, BufferAllocator allocator) {
    this(messageReader, allocator, CompressionCodec.Factory.INSTANCE);
  }

  /**
   * Constructs a streaming reader from a ReadableByteChannel input. Non-blocking.
   *
   * @param in ReadableByteChannel to read messages from
   * @param allocator to allocate new buffers
   * @param compressionFactory the factory to create compression codec.
   */
  public ArrowStreamReader(
      ReadableByteChannel in,
      BufferAllocator allocator,
      CompressionCodec.Factory compressionFactory) {
    this(new MessageChannelReader(new ReadChannel(in), allocator), allocator, compressionFactory);
  }

  /**
   * Constructs a streaming reader from a ReadableByteChannel input. Non-blocking.
   *
   * @param in ReadableByteChannel to read messages from
   * @param allocator to allocate new buffers
   */
  public ArrowStreamReader(ReadableByteChannel in, BufferAllocator allocator) {
    this(new MessageChannelReader(new ReadChannel(in), allocator), allocator);
  }

  /**
   * Constructs a streaming reader from a ReadableByteChannel input. Non-blocking.
   *
   * @param in InputStream to read messages from
   * @param allocator to allocate new buffers
   * @param compressionFactory the factory to create compression codec.
   */
  public ArrowStreamReader(
      InputStream in, BufferAllocator allocator, CompressionCodec.Factory compressionFactory) {
    this(Channels.newChannel(in), allocator, compressionFactory);
  }

  /**
   * Constructs a streaming reader from an InputStream. Non-blocking.
   *
   * @param in InputStream to read messages from
   * @param allocator to allocate new buffers
   */
  public ArrowStreamReader(InputStream in, BufferAllocator allocator) {
    this(Channels.newChannel(in), allocator);
  }

  /**
   * Get the number of bytes read from the stream since constructing the reader.
   *
   * @return number of bytes
   */
  @Override
  public long bytesRead() {
    return input.bytesRead();
  }

  /**
   * Closes the underlying read source.
   *
   * @throws IOException on error
   */
  @Override
  protected void closeReadSource() throws IOException {
    input.close();
  }

  /**
   * Load the next ArrowRecordBatch to the vector schema root if available.
   *
   * @return true if a batch was read, false on EOS
   * @throws IOException on error
   */
  @Override
  public boolean loadNextBatch() throws IOException {
    return loadNextBatch(input);
  }

  /**
   * Reads the schema message from the beginning of the stream.
   *
   * @return the deserialized arrow schema
   */
  @Override
  protected Schema readSchema() throws IOException {
    return input.readSchema();
  }
}
