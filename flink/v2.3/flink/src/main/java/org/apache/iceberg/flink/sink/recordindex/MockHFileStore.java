/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.flink.sink.recordindex;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.IntFunction;
import java.util.function.ToIntFunction;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.iceberg.Files;
import org.apache.iceberg.flink.maintenance.operator.SerializedEqualityValues;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.IOUtil;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.io.RangeReadable;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * POC variant B: the index as hash-sharded, sorted, immutable files with a block index and a bloom
 * filter each, modelled on Hudi's HFile record index. Every lookup that misses the write buffer
 * reads a block from a file; only file footers stay in memory.
 *
 * <p>Writes are buffered per shard and written as one new file per dirty shard at each checkpoint,
 * or earlier when the buffer is full. The files live at checkpoint {@code N} are recorded in
 * operator state, so restoring {@code N} sees exactly the index as of {@code N}, which is the index
 * the sink commits with the snapshot of checkpoint {@code N}. A shard's files of this run are
 * merged into one when there are more than {@code compactAfterFiles}.
 *
 * <p>Each subtask writes only the keys it owns, so its files of a run never overlap another
 * subtask's. After a restore every subtask reads every restored file; newer files shadow older ones
 * by sequence number, which grows with the checkpoint id. {@link #clear()} voids the subtask's key
 * groups in all older files.
 *
 * <p>Not spec-faithful (#16961): no Iceberg metadata table, no commit of the index by the
 * committer, no compression, no GC of replaced files, and restored files are never merged.
 */
class MockHFileStore implements RecordIndexStore {
  private static final Logger LOG = LoggerFactory.getLogger(MockHFileStore.class);
  // the RocksDB default block size, so A and B read blocks of the same size
  static final int BLOCK_SIZE = 4 * 1024;
  // shortcut: environment knob so a 100M bootstrap writes few large files, a table property if the
  // record index leaves the POC
  static final int MAX_BUFFERED =
      Integer.parseInt(System.getenv().getOrDefault("RECORD_INDEX_MAX_BUFFERED", "500000"));
  static final int COMPACT_AFTER_FILES = 8;

  private static final int MAGIC = 0x52494458;
  private static final int SEQ_COUNTER_BITS = 20;
  private static final int BLOOM_BITS_PER_KEY = 10;
  private static final int BLOOM_HASHES = 7;
  // shortcut: open streams stand in for ranged GETs, which need no open; a smaller pool measures
  // the local file open instead of the read
  private static final int MAX_OPEN_READERS = 16_384;
  private static final byte KIND_FILE = 1;
  private static final byte KIND_VOID = 2;
  private static final byte TOMBSTONE = 0;
  private static final byte LIVE = 1;
  private static final byte LIVE_WITH_DV = 3;
  private static final long NOT_IN_FILE = -2L;
  private static final Comparator<byte[]> UNSIGNED = Arrays::compareUnsigned;

  private final int numShards;
  private final boolean dvPointer;
  private final int subtask;
  private final int attempt;
  private final int maxParallelism;
  private final KeyGroupRange owned;
  private final IntFunction<String> pathOf;
  private final ToIntFunction<String> idOf;
  private final ListState<byte[]> state;
  private final List<List<ShardFile>> shards;
  private final List<Map<SerializedEqualityValues, Long>> buffers;
  private final List<VoidMarker> markers = Lists.newArrayList();
  private final long[] voidSeq;
  private final Map<String, SeekableInputStream> readers;
  private final SortedMap<String, byte[]> pendingRestore = Maps.newTreeMap();
  private final int parallelism;
  private int buffered = 0;
  private long epoch;
  private int counter = 0;
  private String location;
  private FileIO io;

  @SuppressWarnings("checkstyle:ParameterNumber")
  MockHFileStore(
      ListState<byte[]> state,
      Iterable<byte[]> restored,
      long restoredCheckpointId,
      int numShards,
      boolean dvPointer,
      int subtask,
      int parallelism,
      int attempt,
      int maxParallelism,
      KeyGroupRange owned,
      IntFunction<String> pathOf,
      ToIntFunction<String> idOf)
      throws Exception {
    Preconditions.checkArgument(numShards > 0, "Invalid record index shard count: %s", numShards);
    this.state = state;
    this.parallelism = parallelism;
    this.numShards = numShards;
    this.dvPointer = dvPointer;
    this.subtask = subtask;
    this.attempt = attempt;
    this.maxParallelism = maxParallelism;
    this.owned = owned;
    this.pathOf = pathOf;
    this.idOf = idOf;
    this.epoch = restoredCheckpointId + 1;
    this.voidSeq = new long[maxParallelism];
    this.shards = Lists.newArrayListWithCapacity(numShards);
    this.buffers = Lists.newArrayListWithCapacity(numShards);
    for (int i = 0; i < numShards; i++) {
      shards.add(Lists.newArrayList());
      buffers.add(Maps.newHashMap());
    }

    this.readers =
        new LinkedHashMap<>(16, 0.75f, true) {
          @Override
          protected boolean removeEldestEntry(Map.Entry<String, SeekableInputStream> eldest) {
            if (size() > MAX_OPEN_READERS) {
              closeReader(eldest.getValue());
              return true;
            }

            return false;
          }
        };
    for (byte[] encoded : restored) {
      // the same order on every subtask, and one copy of an entry several subtasks emitted
      pendingRestore.put(Base64.getEncoder().encodeToString(encoded), encoded);
    }
  }

  /** Opens the restored files, once the file IO is known. */
  private void restore() throws IOException {
    int index = 0;
    SortedMap<String, byte[]> unique = Maps.newTreeMap(pendingRestore);
    pendingRestore.clear();
    for (byte[] encoded : unique.values()) {
      boolean emitByMe = index++ % parallelism == subtask;
      try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(encoded))) {
        byte kind = in.readByte();
        if (kind == KIND_FILE) {
          String path = in.readUTF();
          long seq = in.readLong();
          long length = in.readLong();
          int shard = in.readInt();
          int restoredShards = in.readInt();
          Preconditions.checkState(
              restoredShards == numShards,
              "POC: record index has %s shards in the restored state, configured %s",
              restoredShards,
              numShards);
          ShardFile file = readFooter(path, seq, length, shard);
          file.ownedByRun = false;
          file.emitByMe = emitByMe;
          shards.get(shard).add(file);
        } else {
          VoidMarker marker = new VoidMarker(in.readInt(), in.readInt(), in.readLong(), emitByMe);
          addMarker(marker);
        }
      }
    }

    for (List<ShardFile> files : shards) {
      files.sort(Comparator.comparingLong(file -> file.seq));
    }

    report();
  }

  @Override
  public void useLocation(String newLocation, FileIO fileIO) {
    if (location == null) {
      this.location = RecordIndexIoOverride.location(newLocation);
      this.io = RecordIndexIoOverride.io(fileIO);
      try {
        restore();
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
  }

  @Override
  public long get(SerializedEqualityValues key) throws IOException {
    byte[] bytes = key.data();
    long hash = hash(bytes);
    int shard = shardOf(hash);
    Long pending = buffers.get(shard).get(key);
    if (pending != null) {
      RecordIndexMetrics.BUFFER_HITS.increment();
      return pending;
    }

    List<ShardFile> files = shards.get(shard);
    long minSeq = markers.isEmpty() ? 0 : voidSeq[keyGroup(key)];
    long bloomHash = mix(hash);
    for (int i = files.size() - 1; i >= 0; i--) {
      ShardFile file = files.get(i);
      if (file.seq < minSeq) {
        return ABSENT;
      }

      if (!file.mightContain(bloomHash)) {
        RecordIndexMetrics.BLOOM_SKIPS.increment();
        continue;
      }

      RecordIndexMetrics.FILES_PROBED.increment();
      long found = probe(file, bytes);
      if (found != NOT_IN_FILE) {
        return found;
      }
    }

    return ABSENT;
  }

  @Override
  public void put(SerializedEqualityValues key, long packed) throws IOException {
    Preconditions.checkArgument(packed >= 0, "Invalid location: %s", packed);
    buffer(key, packed);
  }

  @Override
  public void remove(SerializedEqualityValues key) throws IOException {
    buffer(key, ABSENT);
  }

  private void buffer(SerializedEqualityValues key, long value) throws IOException {
    if (buffers.get(shardOf(hash(key.data()))).put(key, value) == null) {
      buffered++;
      if (buffered >= MAX_BUFFERED) {
        flush();
      }
    }
  }

  @Override
  public void clear() {
    for (Map<SerializedEqualityValues, Long> buffer : buffers) {
      buffer.clear();
    }

    this.buffered = 0;
    for (List<ShardFile> files : shards) {
      files.removeIf(file -> file.ownedByRun);
    }

    addMarker(new VoidMarker(owned.getStartKeyGroup(), owned.getEndKeyGroup(), nextSeq(), true));
    report();
  }

  @Override
  public void snapshotState(long checkpointId) throws Exception {
    flush();
    List<byte[]> encoded = Lists.newArrayList();
    for (List<ShardFile> files : shards) {
      for (ShardFile file : files) {
        if (file.ownedByRun || file.emitByMe) {
          encoded.add(file.encode(numShards));
        }
      }
    }

    for (VoidMarker marker : markers) {
      if (marker.emitByMe) {
        encoded.add(marker.encode());
      }
    }

    int index = 0;
    for (byte[] pending : pendingRestore.values()) {
      if (index++ % parallelism == subtask) {
        encoded.add(pending);
      }
    }

    state.update(encoded);
    this.epoch = Math.max(epoch, checkpointId + 1);
    this.counter = 0;
  }

  @Override
  public long persistedBytes() {
    long bytes = 0;
    for (List<ShardFile> files : shards) {
      for (ShardFile file : files) {
        bytes += file.length;
      }
    }

    return bytes;
  }

  @Override
  public void close() {
    for (SeekableInputStream reader : readers.values()) {
      closeReader(reader);
    }

    readers.clear();
  }

  private void flush() throws IOException {
    if (buffered == 0) {
      return;
    }

    Preconditions.checkState(location != null, "POC: record index location is not set");
    long start = System.nanoTime();
    int entries = buffered;
    int written = 0;
    for (int shard = 0; shard < numShards; shard++) {
      Map<SerializedEqualityValues, Long> buffer = buffers.get(shard);
      if (buffer.isEmpty()) {
        continue;
      }

      long seq = nextSeq();
      SortedMap<byte[], long[]> sorted = new TreeMap<>(UNSIGNED);
      for (Map.Entry<SerializedEqualityValues, Long> entry : buffer.entrySet()) {
        sorted.put(entry.getKey().data(), new long[] {entry.getValue(), epoch});
      }

      buffer.clear();
      // #16961 keeps region files disjoint, so it would rewrite the whole shard instead
      for (ShardFile file : shards.get(shard)) {
        RecordIndexMetrics.SPEC_REWRITE_BYTES.add(file.length);
      }

      shards.get(shard).add(write(shard, seq, sorted));
      written++;
      compactIfNeeded(shard);
    }

    this.buffered = 0;
    report();
    LOG.info(
        "Record index subtask {} flushed {} entries to {} shard files in {} ms; {} live files",
        subtask,
        entries,
        written,
        (System.nanoTime() - start) / 1_000_000,
        shards.stream().mapToInt(List::size).sum());
  }

  private void compactIfNeeded(int shard) throws IOException {
    List<ShardFile> files = shards.get(shard);
    List<ShardFile> mine = Lists.newArrayList();
    boolean older = false;
    for (ShardFile file : files) {
      if (file.ownedByRun) {
        mine.add(file);
      } else {
        older = true;
      }
    }

    if (mine.size() <= COMPACT_AFTER_FILES) {
      return;
    }

    // oldest first, so a newer file's entry replaces an older one
    SortedMap<byte[], long[]> merged = new TreeMap<>(UNSIGNED);
    long seq = 0;
    for (ShardFile file : mine) {
      seq = Math.max(seq, file.seq);
      readAll(file, merged);
    }

    boolean keepTombstones = older || !markers.isEmpty();
    if (!keepTombstones) {
      merged.values().removeIf(value -> value[0] == ABSENT);
    }

    files.removeAll(mine);
    for (ShardFile file : mine) {
      SeekableInputStream reader = readers.remove(file.path);
      if (reader != null) {
        closeReader(reader);
      }
    }

    files.add(write(shard, seq, merged));
    RecordIndexMetrics.COMPACTIONS.increment();
  }

  @SuppressWarnings("checkstyle:CyclomaticComplexity")
  private ShardFile write(int shard, long seq, SortedMap<byte[], long[]> sorted)
      throws IOException {
    String path =
        String.format(
            Locale.ROOT,
            "%s/shard-%05d-%019d-%d-%d-%s.ridx",
            location,
            shard,
            seq,
            subtask,
            attempt,
            UUID.randomUUID());
    Map<String, Integer> paths = Maps.newLinkedHashMap();
    Map<Long, Integer> snapshots = Maps.newLinkedHashMap();
    long[] bloom = new long[Math.max(1, (sorted.size() * BLOOM_BITS_PER_KEY + 63) / 64)];
    List<byte[]> firstKeys = Lists.newArrayList();
    List<Long> offsets = Lists.newArrayList();
    List<Integer> lengths = Lists.newArrayList();
    ByteArrayOutputStream block = new ByteArrayOutputStream(BLOCK_SIZE + 256);
    long written = 0;
    byte[] previous = null;
    try (PositionOutputStream out = outputFile(path).create()) {
      for (Map.Entry<byte[], long[]> entry : sorted.entrySet()) {
        byte[] key = entry.getKey();
        if (block.size() == 0) {
          firstKeys.add(key);
          previous = null;
        }

        setBloom(bloom, mix(hash(key)));
        // prefix encoding, as HFile and RocksDB data blocks do
        int shared = previous == null ? 0 : sharedPrefix(previous, key);
        writeVarint(block, shared);
        writeVarint(block, key.length - shared);
        block.write(key, shared, key.length - shared);
        previous = key;
        long value = entry.getValue()[0];
        if (value == ABSENT) {
          block.write(TOMBSTONE);
        } else {
          int fileId = (int) (value >>> 32);
          String dataPath = pathOf.apply(fileId);
          block.write(dvPointer ? LIVE_WITH_DV : LIVE);
          writeVarint(block, paths.computeIfAbsent(dataPath, unused -> paths.size()));
          writeVarint(block, value & 0xFFFFFFFFL);
          writeVarint(
              block, snapshots.computeIfAbsent(entry.getValue()[1], unused -> snapshots.size()));
          if (dvPointer) {
            writeVarint(
                block, paths.computeIfAbsent(DvPointers.dvPath(dataPath), unused -> paths.size()));
            writeVarint(block, DvPointers.blobOffset(fileId));
          }
        }

        if (block.size() >= BLOCK_SIZE) {
          offsets.add(written);
          lengths.add(block.size());
          written += block.size();
          block.writeTo(out);
          block.reset();
        }
      }

      if (block.size() > 0) {
        offsets.add(written);
        lengths.add(block.size());
        written += block.size();
        block.writeTo(out);
      }

      ByteArrayOutputStream footerBytes = new ByteArrayOutputStream();
      try (DataOutputStream footer = new DataOutputStream(footerBytes)) {
        footer.writeInt(sorted.size());
        footer.writeInt(firstKeys.size());
        for (int i = 0; i < firstKeys.size(); i++) {
          footer.writeInt(firstKeys.get(i).length);
          footer.write(firstKeys.get(i));
          footer.writeLong(offsets.get(i));
          footer.writeInt(lengths.get(i));
        }

        footer.writeInt(bloom.length);
        for (long word : bloom) {
          footer.writeLong(word);
        }

        footer.writeInt(paths.size());
        for (String dataPath : paths.keySet()) {
          footer.writeUTF(dataPath);
        }

        footer.writeInt(snapshots.size());
        for (Long snapshot : snapshots.keySet()) {
          footer.writeLong(snapshot);
        }

        footer.writeLong(written);
        footer.writeInt(MAGIC);
      }

      footerBytes.writeTo(out);
      written += footerBytes.size();
    }

    RecordIndexMetrics.FILES_WRITTEN.increment();
    RecordIndexMetrics.BYTES_WRITTEN.add(written);
    ShardFile file = new ShardFile(path, seq, written, shard, sorted.size());
    file.firstKeys = firstKeys.toArray(new byte[0][]);
    file.offsets = offsets.stream().mapToLong(Long::longValue).toArray();
    file.lengths = lengths.stream().mapToInt(Integer::intValue).toArray();
    file.bloom = bloom;
    file.paths = paths.keySet().toArray(new String[0]);
    file.snapshots = snapshots.keySet().stream().mapToLong(Long::longValue).toArray();
    file.ownedByRun = true;
    return file;
  }

  private ShardFile readFooter(String path, long seq, long length, int shard) throws IOException {
    SeekableInputStream in = reader(path);
    byte[] tail = new byte[12];
    readRange(in, length - tail.length, tail);
    DataInputStream tailIn = new DataInputStream(new ByteArrayInputStream(tail));
    long footerOffset = tailIn.readLong();
    Preconditions.checkState(tailIn.readInt() == MAGIC, "Not a record index file: %s", path);
    byte[] footerBytes = new byte[(int) (length - footerOffset)];
    readRange(in, footerOffset, footerBytes);
    try (DataInputStream footer = new DataInputStream(new ByteArrayInputStream(footerBytes))) {
      ShardFile file = new ShardFile(path, seq, length, shard, footer.readInt());
      int blocks = footer.readInt();
      file.firstKeys = new byte[blocks][];
      file.offsets = new long[blocks];
      file.lengths = new int[blocks];
      for (int i = 0; i < blocks; i++) {
        file.firstKeys[i] = new byte[footer.readInt()];
        footer.readFully(file.firstKeys[i]);
        file.offsets[i] = footer.readLong();
        file.lengths[i] = footer.readInt();
      }

      file.bloom = new long[footer.readInt()];
      for (int i = 0; i < file.bloom.length; i++) {
        file.bloom[i] = footer.readLong();
      }

      file.paths = new String[footer.readInt()];
      for (int i = 0; i < file.paths.length; i++) {
        file.paths[i] = footer.readUTF();
      }

      file.snapshots = new long[footer.readInt()];
      for (int i = 0; i < file.snapshots.length; i++) {
        file.snapshots[i] = footer.readLong();
      }

      return file;
    }
  }

  private long probe(ShardFile file, byte[] key) throws IOException {
    int low = 0;
    int high = file.firstKeys.length - 1;
    int blockIndex = -1;
    while (low <= high) {
      int mid = (low + high) >>> 1;
      if (Arrays.compareUnsigned(file.firstKeys[mid], key) <= 0) {
        blockIndex = mid;
        low = mid + 1;
      } else {
        high = mid - 1;
      }
    }

    if (blockIndex < 0) {
      return NOT_IN_FILE;
    }

    byte[] block = readBlock(file, blockIndex);
    int[] pos = {0};
    byte[] current = new byte[Math.max(64, key.length)];
    while (pos[0] < block.length) {
      int shared = (int) readVarint(block, pos);
      int unshared = (int) readVarint(block, pos);
      if (current.length < shared + unshared) {
        current = Arrays.copyOf(current, shared + unshared);
      }

      System.arraycopy(block, pos[0], current, shared, unshared);
      pos[0] += unshared;
      int cmp = Arrays.compareUnsigned(current, 0, shared + unshared, key, 0, key.length);
      byte kind = block[pos[0]++];
      if (cmp == 0) {
        if (kind == TOMBSTONE) {
          return ABSENT;
        }

        String dataPath = file.paths[(int) readVarint(block, pos)];
        long position = readVarint(block, pos);
        readVarint(block, pos);
        if (kind == LIVE_WITH_DV) {
          readVarint(block, pos);
          readVarint(block, pos);
        }

        int fileId = idOf.applyAsInt(dataPath);
        Preconditions.checkState(fileId >= 0, "POC: record index names unknown file %s", dataPath);
        return ((long) fileId << 32) | position;
      } else if (cmp > 0) {
        return NOT_IN_FILE;
      }

      skipValue(block, pos, kind);
    }

    return NOT_IN_FILE;
  }

  private void readAll(ShardFile file, SortedMap<byte[], long[]> into) throws IOException {
    int blocks = file.firstKeys.length;
    if (blocks == 0) {
      return;
    }

    // a scan reads the data blocks as one range, one GET on an object store
    long start = file.offsets[0];
    byte[] data = new byte[(int) (file.offsets[blocks - 1] + file.lengths[blocks - 1] - start)];
    readRange(reader(file.path), start, data);
    for (int blockIndex = 0; blockIndex < blocks; blockIndex++) {
      byte[] block =
          Arrays.copyOfRange(
              data,
              (int) (file.offsets[blockIndex] - start),
              (int) (file.offsets[blockIndex] - start) + file.lengths[blockIndex]);
      int[] pos = {0};
      byte[] previous = new byte[0];
      while (pos[0] < block.length) {
        int shared = (int) readVarint(block, pos);
        int unshared = (int) readVarint(block, pos);
        byte[] key = Arrays.copyOf(previous, shared + unshared);
        System.arraycopy(block, pos[0], key, shared, unshared);
        pos[0] += unshared;
        previous = key;
        byte kind = block[pos[0]++];
        if (kind == TOMBSTONE) {
          into.put(key, new long[] {ABSENT, 0});
          continue;
        }

        String dataPath = file.paths[(int) readVarint(block, pos)];
        long position = readVarint(block, pos);
        long snapshot = file.snapshots[(int) readVarint(block, pos)];
        if (kind == LIVE_WITH_DV) {
          readVarint(block, pos);
          readVarint(block, pos);
        }

        int fileId = idOf.applyAsInt(dataPath);
        Preconditions.checkState(fileId >= 0, "POC: record index names unknown file %s", dataPath);
        into.put(key, new long[] {((long) fileId << 32) | position, snapshot});
      }
    }
  }

  private byte[] readBlock(ShardFile file, int blockIndex) throws IOException {
    byte[] block = new byte[file.lengths[blockIndex]];
    SeekableInputStream in = reader(file.path);
    readRange(in, file.offsets[blockIndex], block);
    RecordIndexMetrics.BLOCK_READS.increment();
    RecordIndexMetrics.BLOCK_READ_BYTES.add(block.length);
    return block;
  }

  /** Reads exactly the range: one bounded GET on an object store, seek and read elsewhere. */
  private static void readRange(SeekableInputStream in, long position, byte[] into)
      throws IOException {
    if (in instanceof RangeReadable) {
      ((RangeReadable) in).readFully(position, into, 0, into.length);
    } else {
      in.seek(position);
      IOUtil.readFully(in, into, 0, into.length);
    }
  }

  private SeekableInputStream reader(String path) {
    SeekableInputStream in = readers.get(path);
    if (in == null) {
      in = inputFile(path).newStream();
      readers.put(path, in);
    }

    return in;
  }

  private static int sharedPrefix(byte[] left, byte[] right) {
    int mismatch = Arrays.mismatch(left, right);
    return mismatch < 0 ? left.length : mismatch;
  }

  /**
   * shortcut: local files bypass the Hadoop local file system, whose create costs about 40 ms here
   * (permission calls); an object store would take one PUT per file and a ranged GET per block.
   */
  private OutputFile outputFile(String path) {
    if (!path.startsWith("file:")) {
      return io.newOutputFile(path);
    }

    File file = new File(URI.create(path).getPath());
    File parent = file.getParentFile();
    // subtasks share the directory, so another one may create it first
    Preconditions.checkState(
        parent.mkdirs() || parent.isDirectory(), "Cannot create directory %s", parent);
    return Files.localOutput(file);
  }

  private InputFile inputFile(String path) {
    return path.startsWith("file:")
        ? Files.localInput(URI.create(path).getPath())
        : io.newInputFile(path);
  }

  private static void skipValue(byte[] block, int[] pos, byte kind) {
    if (kind == TOMBSTONE) {
      return;
    }

    int fields = kind == LIVE_WITH_DV ? 5 : 3;
    for (int i = 0; i < fields; i++) {
      readVarint(block, pos);
    }
  }

  private void addMarker(VoidMarker marker) {
    markers.add(marker);
    for (int group = marker.startKeyGroup; group <= marker.endKeyGroup; group++) {
      voidSeq[group] = Math.max(voidSeq[group], marker.seq);
    }
  }

  private long nextSeq() {
    Preconditions.checkState(counter < (1 << SEQ_COUNTER_BITS), "POC: record index seq overflow");
    return (epoch << SEQ_COUNTER_BITS) | counter++;
  }

  private int keyGroup(SerializedEqualityValues key) {
    return KeyGroupRangeAssignment.assignToKeyGroup(key, maxParallelism);
  }

  private int shardOf(long hash) {
    return Math.floorMod((int) (hash >>> 32), numShards);
  }

  private void report() {
    long entries = 0;
    for (List<ShardFile> files : shards) {
      for (ShardFile file : files) {
        entries += file.entries;
      }
    }

    RecordIndexMetrics.reportStore(this, persistedBytes(), entries);
  }

  static long hash(byte[] bytes) {
    long hash = 0xcbf29ce484222325L;
    for (byte value : bytes) {
      hash = (hash ^ (value & 0xFF)) * 0x100000001b3L;
    }

    return mix(hash);
  }

  private static long mix(long value) {
    long mixed = value;
    mixed = (mixed ^ (mixed >>> 30)) * 0xbf58476d1ce4e5b9L;
    mixed = (mixed ^ (mixed >>> 27)) * 0x94d049bb133111ebL;
    return mixed ^ (mixed >>> 31);
  }

  private static void setBloom(long[] bloom, long hash) {
    int bits = bloom.length * 64;
    int h1 = (int) hash;
    int h2 = (int) (hash >>> 32);
    for (int i = 1; i <= BLOOM_HASHES; i++) {
      int bit = Math.floorMod(h1 + i * h2, bits);
      bloom[bit >>> 6] |= 1L << bit;
    }
  }

  private static void writeVarint(ByteArrayOutputStream out, long value) {
    long remaining = value;
    while ((remaining & ~0x7FL) != 0) {
      out.write((int) ((remaining & 0x7F) | 0x80));
      remaining >>>= 7;
    }

    out.write((int) remaining);
  }

  private static long readVarint(byte[] bytes, int[] pos) {
    long value = 0;
    int shift = 0;
    while (true) {
      byte next = bytes[pos[0]++];
      value |= (long) (next & 0x7F) << shift;
      if ((next & 0x80) == 0) {
        return value;
      }

      shift += 7;
    }
  }

  private static void closeReader(SeekableInputStream in) {
    try {
      in.close();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** A file of one shard, with its footer in memory. */
  private static final class ShardFile {
    private final String path;
    private final long seq;
    private final long length;
    private final int shard;
    private final long entries;
    private byte[][] firstKeys;
    private long[] offsets;
    private int[] lengths;
    private long[] bloom;
    private String[] paths;
    private long[] snapshots;
    private boolean ownedByRun;
    private boolean emitByMe;

    private ShardFile(String path, long seq, long length, int shard, long entries) {
      this.path = path;
      this.seq = seq;
      this.length = length;
      this.shard = shard;
      this.entries = entries;
    }

    private boolean mightContain(long hash) {
      int bits = bloom.length * 64;
      int h1 = (int) hash;
      int h2 = (int) (hash >>> 32);
      for (int i = 1; i <= BLOOM_HASHES; i++) {
        int bit = Math.floorMod(h1 + i * h2, bits);
        if ((bloom[bit >>> 6] & (1L << bit)) == 0) {
          return false;
        }
      }

      return true;
    }

    private byte[] encode(int numShards) throws IOException {
      ByteArrayOutputStream bytes = new ByteArrayOutputStream();
      try (DataOutputStream out = new DataOutputStream(bytes)) {
        out.writeByte(KIND_FILE);
        out.writeUTF(path);
        out.writeLong(seq);
        out.writeLong(length);
        out.writeInt(shard);
        out.writeInt(numShards);
      }

      return bytes.toByteArray();
    }
  }

  /** Voids the entries of older files for a key-group range. */
  private record VoidMarker(int startKeyGroup, int endKeyGroup, long seq, boolean emitByMe) {
    private byte[] encode() throws IOException {
      ByteArrayOutputStream bytes = new ByteArrayOutputStream();
      try (DataOutputStream out = new DataOutputStream(bytes)) {
        out.writeByte(KIND_VOID);
        out.writeInt(startKeyGroup);
        out.writeInt(endKeyGroup);
        out.writeLong(seq);
      }

      return bytes.toByteArray();
    }
  }
}
