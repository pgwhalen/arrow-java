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
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.util.Arrays;
import org.apache.arrow.flatbuf.Footer;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.ipc.message.ArrowBlock;
import org.apache.arrow.vector.ipc.message.ArrowDictionaryBatch;
import org.apache.arrow.vector.ipc.message.ArrowFooter;
import org.apache.arrow.vector.ipc.message.ArrowMessage;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.validate.MetadataV4UnionChecker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads the messages of the Arrow IPC file format, as they are: its schema (from the footer), then
 * its dictionary batches, then its record batches, in the order the footer lists them.
 *
 * <p>{@link ArrowFileReader} reads with it, and also reads the batches in any order.
 */
public class ArrowFileMessageInput implements ArrowBatchReader.MessageInput {

  private static final Logger LOGGER = LoggerFactory.getLogger(ArrowFileMessageInput.class);

  private final SeekableReadChannel in;
  private final BufferAllocator allocator;
  private ArrowFooter footer;
  private int nextDictionaryBatch = 0;
  private int nextRecordBatch = 0;

  /**
   * Reads messages from a SeekableReadChannel.
   *
   * @param in The file.
   * @param allocator to allocate the message bodies
   */
  public ArrowFileMessageInput(SeekableReadChannel in, BufferAllocator allocator) {
    this.in = in;
    this.allocator = allocator;
  }

  /**
   * Reads messages from a SeekableByteChannel.
   *
   * @param in The file.
   * @param allocator to allocate the message bodies
   */
  public ArrowFileMessageInput(SeekableByteChannel in, BufferAllocator allocator) {
    this(new SeekableReadChannel(in), allocator);
  }

  /** Reads the schema from the footer. */
  @Override
  public Schema readSchema() throws IOException {
    return footer().getSchema();
  }

  /** The footer, read the first time it is needed. */
  ArrowFooter footer() throws IOException {
    if (footer == null) {
      if (in.size() <= (ArrowMagic.MAGIC_LENGTH * 2 + 4)) {
        throw new InvalidArrowFileException("file too small: " + in.size());
      }
      ByteBuffer buffer = ByteBuffer.allocate(4 + ArrowMagic.MAGIC_LENGTH);
      long footerLengthOffset = in.size() - buffer.remaining();
      in.setPosition(footerLengthOffset);
      in.readFully(buffer);
      buffer.flip();
      byte[] array = buffer.array();
      if (!ArrowMagic.validateMagic(Arrays.copyOfRange(array, 4, array.length))) {
        throw new InvalidArrowFileException(
            "missing Magic number " + Arrays.toString(buffer.array()));
      }
      int footerLength = MessageSerializer.bytesToInt(array);
      if (footerLength <= 0
          || footerLength + ArrowMagic.MAGIC_LENGTH * 2 + 4 > in.size()
          || footerLength > footerLengthOffset) {
        throw new InvalidArrowFileException("invalid footer length: " + footerLength);
      }
      long footerOffset = footerLengthOffset - footerLength;
      LOGGER.debug("Footer starts at {}, length: {}", footerOffset, footerLength);
      ByteBuffer footerBuffer = ByteBuffer.allocate(footerLength);
      in.setPosition(footerOffset);
      in.readFully(footerBuffer);
      footerBuffer.flip();
      Footer footerFB = Footer.getRootAsFooter(footerBuffer);
      this.footer = new ArrowFooter(footerFB);
      MetadataV4UnionChecker.checkRead(footer.getSchema(), footer.getMetadataVersion());
    }
    return footer;
  }

  /** The footer, or null if it has not been read yet. */
  ArrowFooter footerIfRead() {
    return footer;
  }

  @Override
  public ArrowMessage readNext() throws IOException {
    final ArrowFooter footer = footer();
    if (nextDictionaryBatch < footer.getDictionaries().size()) {
      return readDictionaryBatch(footer.getDictionaries().get(nextDictionaryBatch++));
    }
    if (nextRecordBatch < footer.getRecordBatches().size()) {
      return readRecordBatch(footer.getRecordBatches().get(nextRecordBatch++));
    }
    return null;
  }

  /** Reads the dictionary batch at the given block of the footer. */
  ArrowDictionaryBatch readDictionaryBatch(ArrowBlock block) throws IOException {
    LOGGER.debug(
        "DictionaryRecordBatch at {}, metadata: {}, body: {}",
        block.getOffset(),
        block.getMetadataLength(),
        block.getBodyLength());
    in.setPosition(block.getOffset());
    ArrowDictionaryBatch batch = MessageSerializer.deserializeDictionaryBatch(in, block, allocator);
    if (batch == null) {
      throw new IOException("Invalid file. No batch at offset: " + block.getOffset());
    }
    return batch;
  }

  /** Reads the record batch at the given block of the footer. */
  ArrowRecordBatch readRecordBatch(ArrowBlock block) throws IOException {
    LOGGER.debug(
        "RecordBatch at {}, metadata: {}, body: {}",
        block.getOffset(),
        block.getMetadataLength(),
        block.getBodyLength());
    in.setPosition(block.getOffset());
    ArrowRecordBatch batch = MessageSerializer.deserializeRecordBatch(in, block, allocator);
    if (batch == null) {
      throw new IOException("Invalid file. No batch at offset: " + block.getOffset());
    }
    return batch;
  }

  /**
   * Get the number of bytes read from the file since constructing the input.
   *
   * @return number of bytes
   */
  public long bytesRead() {
    return in.bytesRead();
  }

  @Override
  public void close() throws IOException {
    in.close();
  }
}
