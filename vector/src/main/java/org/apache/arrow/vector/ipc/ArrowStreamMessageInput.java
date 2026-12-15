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
import org.apache.arrow.flatbuf.MessageHeader;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.ipc.message.ArrowMessage;
import org.apache.arrow.vector.ipc.message.MessageChannelReader;
import org.apache.arrow.vector.ipc.message.MessageResult;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.MetadataVersion;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.validate.MetadataV4UnionChecker;

/**
 * Reads the messages of the Arrow IPC stream format, as they are: its schema, then its dictionary
 * and record batches in the order they were written.
 */
public class ArrowStreamMessageInput implements ArrowBatchReader.MessageInput {

  private final MessageChannelReader messageReader;
  private final BufferAllocator allocator;

  /**
   * Reads messages from a MessageChannelReader. Non-blocking.
   *
   * @param messageReader reader used to get messages from a ReadChannel
   * @param allocator to allocate the message bodies
   */
  public ArrowStreamMessageInput(MessageChannelReader messageReader, BufferAllocator allocator) {
    this.messageReader = messageReader;
    this.allocator = allocator;
  }

  /**
   * Reads messages from a ReadableByteChannel. Non-blocking.
   *
   * @param in ReadableByteChannel to read messages from
   * @param allocator to allocate the message bodies
   */
  public ArrowStreamMessageInput(ReadableByteChannel in, BufferAllocator allocator) {
    this(new MessageChannelReader(new ReadChannel(in), allocator), allocator);
  }

  /**
   * Reads messages from an InputStream. Non-blocking.
   *
   * @param in InputStream to read messages from
   * @param allocator to allocate the message bodies
   */
  public ArrowStreamMessageInput(InputStream in, BufferAllocator allocator) {
    this(Channels.newChannel(in), allocator);
  }

  /**
   * Reads the schema message from the beginning of the stream.
   *
   * @return the deserialized arrow schema
   */
  @Override
  public Schema readSchema() throws IOException {
    MessageResult result = messageReader.readNext();

    if (result == null) {
      throw new IOException("Unexpected end of input. Missing schema.");
    }

    if (result.getMessage().headerType() != MessageHeader.Schema) {
      throw new IOException("Expected schema but header was " + result.getMessage().headerType());
    }

    final Schema schema = MessageSerializer.deserializeSchema(result.getMessage());
    MetadataV4UnionChecker.checkRead(
        schema, MetadataVersion.fromFlatbufID(result.getMessage().version()));
    return schema;
  }

  @Override
  public ArrowMessage readNext() throws IOException {
    MessageResult result = messageReader.readNext();

    // Reached EOS
    if (result == null) {
      return null;
    }

    ArrowBuf bodyBuffer = result.getBodyBuffer();
    // For zero-length batches, need an empty buffer to deserialize the batch
    if (bodyBuffer == null) {
      bodyBuffer = allocator.getEmpty();
    }

    if (result.getMessage().headerType() == MessageHeader.RecordBatch) {
      return MessageSerializer.deserializeRecordBatch(result.getMessage(), bodyBuffer);
    } else if (result.getMessage().headerType() == MessageHeader.DictionaryBatch) {
      return MessageSerializer.deserializeDictionaryBatch(result.getMessage(), bodyBuffer);
    } else {
      throw new IOException(
          "Expected RecordBatch or DictionaryBatch but header was "
              + result.getMessage().headerType());
    }
  }

  /**
   * Get the number of bytes read from the stream since constructing the input.
   *
   * @return number of bytes
   */
  public long bytesRead() {
    return messageReader.bytesRead();
  }

  @Override
  public void close() throws IOException {
    messageReader.close();
  }
}
