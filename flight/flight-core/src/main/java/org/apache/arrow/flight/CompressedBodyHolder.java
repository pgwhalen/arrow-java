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
package org.apache.arrow.flight;

import io.grpc.Drainable;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import org.apache.arrow.memory.ArrowBuf;

/**
 * Manages the lifetime of the compressed bodies that one side of a Flight call has sent.
 *
 * <p>An uncompressed body is a view of the writer's vectors. A compressed body is owned by the
 * message alone, which the writer closes as soon as it has handed it to gRPC, so something else
 * must keep it alive while gRPC needs it, and release it afterwards.
 *
 * <p><b>While the writer is writing</b>, references to the Arrow buffers are held, without copying
 * them:
 *
 * <ul>
 *   <li>by each serialized stream, until gRPC closes it;
 *   <li>on clients, by this holder, as a gRPC client call may serialize a message object after the
 *       writer has closed it, e.g. while the call is not yet connected. It holds a record batch's
 *       body until the next record batch is sent, by which time the writer has refilled the root
 *       and an uncompressed body would be gone too, and a dictionary batch's body like the writer's
 *       dictionary vectors. Servers do not need this: a server call serializes each message as it
 *       is sent.
 * </ul>
 *
 * <p>So while a client is writing, each compressed dictionary is in memory twice: as the writer's
 * vector, and as the compressed body held here. It is kept even after it has been sent, since gRPC
 * may serialize the message again to retry the call, and does not say when it no longer will. If it
 * were released, a retry would fail worse than an uncompressed one (see GH-0000 below).
 *
 * <p><b>Once the writer is done, or the call has ended</b>, all those references are released at
 * once, rather than whenever gRPC gets to it, because:
 *
 * <ul>
 *   <li>gRPC reports the end of a call asynchronously, but the writer may close its allocator as
 *       soon as {@code completed()} or {@code error()} returns;
 *   <li>gRPC may never close a stream. The in-process transport discards the streams written to a
 *       call that has already been closed, and those still queued for a client that cancels after
 *       the server has completed the call.
 * </ul>
 *
 * <p>gRPC may also still need them, though: a call may not have connected yet, and an in-process
 * peer may not have read everything. What is left of those bodies is therefore first copied to the
 * heap, where it is valid for as long as gRPC wants it, and is garbage collected if gRPC forgets
 * it. Normally that is at most a client's dictionaries and last record batch; no other message is
 * copied.
 *
 * <p><b>Known issue, GH-0000.</b> This class only makes compressed bodies live at least as long as
 * uncompressed ones. It does not fix the existing bug, which affects compressed and uncompressed
 * messages alike, that Flight treats {@code onNext} as the end of a message's life while gRPC may
 * still serialize the message, or serialize it again when it retries the call. On a retry, gRPC
 * replays every message sent so far, but the bodies of all record batches before the last one have
 * been released here (if compressed) or overwritten by the writer (if not). See {@code
 * ArrowMessage#asInputStream} for the details. GH-0000 will have clients keep every message's
 * buffers, whether compressed or not, until gRPC is done with the message object, i.e. until the
 * call commits or ends. This class is where the compressed bodies would be kept for that long.
 */
final class CompressedBodyHolder {
  // Guards the fields below. Never held while calling out, so it can be taken under any other lock.
  private final Object stateLock = new Object();
  private final List<ArrowMessage> dictionaries = new ArrayList<>();
  private ArrowMessage lastBatch = null;
  private final Set<BodyStream> openStreams = Collections.newSetFromMap(new IdentityHashMap<>());
  private boolean released = false;

  // Held while releasing, so that nobody returns from writerDone() or callEnded() while the other
  // is still at it.
  private final Object releaseLock = new Object();

  /** Hold the compressed body, if any, of a message that a client has just sent. */
  void sent(ArrowMessage message) {
    if (message.getCompressedBody().isEmpty()) {
      return;
    }
    final ArrowMessage previousBatch;
    synchronized (stateLock) {
      if (released) {
        return;
      }
      message.getCompressedBody().forEach(buf -> buf.getReferenceManager().retain());
      if (message.getMessageType() == ArrowMessage.HeaderType.DICTIONARY_BATCH) {
        dictionaries.add(message);
        return;
      }
      previousBatch = lastBatch;
      lastBatch = message;
    }
    if (previousBatch != null) {
      releaseBody(previousBatch);
    }
  }

  /**
   * Track a serialized message that references a compressed body, so that the body is released when
   * the writer is done or the call ends even if gRPC does not close the stream.
   *
   * @return the stream to hand to gRPC.
   */
  InputStream track(InputStream stream) {
    final BodyStream tracked = new BodyStream(stream);
    final boolean alreadyReleased;
    synchronized (stateLock) {
      alreadyReleased = released;
      if (!alreadyReleased) {
        openStreams.add(tracked);
      }
    }
    if (alreadyReleased) {
      tracked.moveToHeap();
    }
    return tracked;
  }

  /**
   * Release all Arrow memory, as the writer has ended its side of the call and may now close its
   * allocator. gRPC may not have serialized the messages held here yet, so they remain
   * serializable.
   */
  void writerDone() {
    release(/* keepMessagesSerializable */ true);
  }

  /** Release all Arrow memory, as the call has ended and gRPC serializes no more messages. */
  void callEnded() {
    release(/* keepMessagesSerializable */ false);
  }

  private void release(boolean keepMessagesSerializable) {
    synchronized (releaseLock) {
      final List<ArrowMessage> messages;
      final List<BodyStream> streams;
      synchronized (stateLock) {
        released = true;
        messages = new ArrayList<>(dictionaries);
        if (lastBatch != null) {
          messages.add(lastBatch);
        }
        streams = new ArrayList<>(openStreams);
        dictionaries.clear();
        lastBatch = null;
        openStreams.clear();
      }
      RuntimeException failure = null;
      for (ArrowMessage message : messages) {
        try {
          if (keepMessagesSerializable) {
            message.moveCompressedBodyToHeap();
          }
        } catch (RuntimeException e) {
          failure = e;
        } finally {
          releaseBody(message);
        }
      }
      for (BodyStream stream : streams) {
        try {
          // Even if the call has ended, the peer of an in-process call may be reading the stream.
          stream.moveToHeap();
        } catch (RuntimeException e) {
          failure = e;
        }
      }
      if (failure != null) {
        throw failure;
      }
    }
  }

  private static void releaseBody(ArrowMessage message) {
    for (ArrowBuf buf : message.getCompressedBody()) {
      buf.getReferenceManager().release();
    }
  }

  /** A serialized message, which can let go of the Arrow buffers it references before its end. */
  private final class BodyStream extends InputStream implements Drainable {
    private InputStream delegate;
    private boolean closed = false;

    BodyStream(InputStream delegate) {
      this.delegate = delegate;
    }

    /** Copy what has not been read to the heap and release the Arrow buffers. */
    synchronized void moveToHeap() {
      if (closed) {
        return;
      }
      final InputStream arrow = delegate;
      // If copying fails (out of memory), reading must fail too rather than end early.
      delegate =
          new InputStream() {
            @Override
            public int read() throws IOException {
              throw new IOException("The message body was released");
            }
          };
      try (arrow) {
        delegate = new ByteArrayInputStream(arrow.readAllBytes());
      } catch (IOException e) {
        throw new IllegalStateException("Could not copy message body", e);
      }
    }

    @Override
    public synchronized int read() throws IOException {
      return delegate.read();
    }

    @Override
    public synchronized int read(byte[] b, int off, int len) throws IOException {
      return delegate.read(b, off, len);
    }

    @Override
    public synchronized long skip(long n) throws IOException {
      return delegate.skip(n);
    }

    @Override
    public synchronized int available() throws IOException {
      return delegate.available();
    }

    @Override
    public synchronized int drainTo(OutputStream target) throws IOException {
      if (delegate instanceof Drainable) {
        return ((Drainable) delegate).drainTo(target);
      }
      return (int) delegate.transferTo(target);
    }

    @Override
    public void close() throws IOException {
      synchronized (stateLock) {
        openStreams.remove(this);
      }
      synchronized (this) {
        if (!closed) {
          closed = true;
          delegate.close();
        }
      }
    }
  }
}
