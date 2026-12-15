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
import java.util.Optional;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.compression.CompressionCodec;
import org.apache.arrow.vector.compression.CompressionUtil;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.message.ArrowBlock;
import org.apache.arrow.vector.ipc.message.ArrowDictionaryBatch;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Abstract base class for implementing Arrow writers for IPC over a WriteChannel: the messages of
 * an {@link ArrowBatchWriter}, serialized as an IPC stream or file.
 */
public abstract class ArrowWriter extends ArrowBatchWriter {

  protected static final Logger LOGGER = LoggerFactory.getLogger(ArrowWriter.class);

  protected final WriteChannel out;

  private boolean ended = false;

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
   * <p>The codec and level are combined with {@code option} into the options this writer uses, and
   * the codec is created with {@code compressionFactory}:
   *
   * <ul>
   *   <li>If the option does not request compression, the explicit codec and level apply, and any
   *       level of the option is ignored: it was not meant for the explicit codec.
   *   <li>Otherwise the explicit codec must be the option's. The explicit level applies if present,
   *       else the option's; two different levels conflict.
   * </ul>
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
    super(root, provider, option, compressionFactory, codecType, compressionLevel);
    this.out = new WriteChannel(out);
  }

  public void start() throws IOException {
    ensureStarted();
  }

  /**
   * Not supported: this writer writes to the channel it was constructed with.
   *
   * @throws IllegalStateException always.
   */
  @Override
  public void start(MessageOutput output) {
    throw new IllegalStateException(
        "An ArrowWriter writes to the channel it was constructed with, not to a MessageOutput");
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
      out.close();
    } catch (Exception e) {
      throw new RuntimeException(e);
    } finally {
      super.close();
    }
  }

  // ---- The messages are serialized to the channel, compressed as they are unloaded. ----

  @Override
  void startMessages() throws IOException {
    startInternal(out);
    // write the schema - for file formats this is duplicated in the footer, but matches
    // the streaming format
    MessageSerializer.serialize(out, schema, option);
  }

  @Override
  void writeRootBatch() throws IOException {
    try (ArrowRecordBatch batch = compressingUnloader.getRecordBatch()) {
      writeRecordBatch(batch);
    }
  }

  @Override
  void writeDictionaryAsIs(ArrowDictionaryBatch batch) throws IOException {
    writeDictionaryBatch(batch);
  }

  @Override
  void writeBatchAsIs(ArrowRecordBatch batch) throws IOException {
    writeRecordBatch(batch);
  }

  @Override
  CompressionCodec dictionaryUnloadCodec() {
    return codec;
  }

  @Override
  void writeDictionaryMessage(ArrowDictionaryBatch batch) throws IOException {
    writeDictionaryBatch(batch);
  }
}
