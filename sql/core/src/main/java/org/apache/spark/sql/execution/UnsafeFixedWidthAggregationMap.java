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

package org.apache.spark.sql.execution;

import java.io.IOException;

import javax.annotation.Nullable;

import org.apache.spark.SparkEnv;
import org.apache.spark.TaskContext;
import org.apache.spark.internal.config.package$;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.UnsafeProjection;
import org.apache.spark.sql.catalyst.expressions.UnsafeRow;
import org.apache.spark.sql.catalyst.plans.logical.Aggregate$;
import org.apache.spark.sql.catalyst.util.UnsafeRowKeyOperations;
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils$;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.unsafe.KVIterator;
import org.apache.spark.unsafe.Platform;
import org.apache.spark.unsafe.map.BytesToBytesMap;

/**
 * Unsafe-based HashMap for performing aggregations where the aggregated values are fixed-width.
 *
 * This map supports a maximum of 2 billion keys.
 */
public final class UnsafeFixedWidthAggregationMap {

  /**
   * An empty aggregation buffer, encoded in UnsafeRow format. When inserting a new key into the
   * map, we copy this buffer and use it as the value.
   */
  private final byte[] emptyAggregationBuffer;

  private final StructType aggregationBufferSchema;

  private final StructType groupingKeySchema;

  /**
   * Encodes grouping keys as UnsafeRows.
   */
  private final UnsafeProjection groupingKeyProjection;

  private final UnsafeRowKeyOperations keyOperations;

  /**
   * A hashmap which maps from opaque bytearray keys to bytearray values.
   */
  private final BytesToBytesMap map;

  /**
   * Re-used pointer to the current aggregation buffer
   */
  private final UnsafeRow currentAggregationBuffer;

  /**
   * The map location of the current aggregation buffer, valid until the next lookup.
   */
  private BytesToBytesMap.Location currentLocation;

  /**
   * The key of the current group if it is not in the map yet, see
   * {@link #getAggregationBufferForReplace}.
   */
  private UnsafeRow pendingKey;

  private final UnsafeRow emptyBufferRow;

  /**
   * @return true if UnsafeFixedWidthAggregationMap supports aggregation buffers with the given
   *         schema, false otherwise.
   */
  public static boolean supportsAggregationBufferSchema(StructType schema) {
    return Aggregate$.MODULE$.isAggregateBufferMutable(schema);
  }

  /**
   * Create a new UnsafeFixedWidthAggregationMap.
   *
   * @param emptyAggregationBuffer the default value for new keys (a "zero" of the agg. function)
   * @param aggregationBufferSchema the schema of the aggregation buffer, used for row conversion.
   * @param groupingKeySchema the schema of the grouping key, used for row conversion.
   * @param taskContext the current task context.
   * @param initialCapacity the initial capacity of the map (a sizing hint to avoid re-hashing).
   * @param pageSizeBytes the data page size, in bytes; limits the maximum record size.
   */
  public UnsafeFixedWidthAggregationMap(
      InternalRow emptyAggregationBuffer,
      StructType aggregationBufferSchema,
      StructType groupingKeySchema,
      TaskContext taskContext,
      int initialCapacity,
      long pageSizeBytes) {
    this.aggregationBufferSchema = aggregationBufferSchema;
    this.currentAggregationBuffer = new UnsafeRow(aggregationBufferSchema.length());
    this.groupingKeyProjection = UnsafeProjection.create(groupingKeySchema);
    this.groupingKeySchema = groupingKeySchema;
    this.keyOperations = UnsafeRowUtils$.MODULE$.isBinaryStable(groupingKeySchema) ?
      null : new UnsafeRowKeyOperations(groupingKeySchema);
    this.map = new BytesToBytesMap(
      taskContext.taskMemoryManager(),
      initialCapacity,
      pageSizeBytes,
      keyOperations);

    // Initialize the buffer for aggregation value
    final UnsafeProjection valueProjection = UnsafeProjection.create(aggregationBufferSchema);
    this.emptyAggregationBuffer = valueProjection.apply(emptyAggregationBuffer).getBytes();
    this.emptyBufferRow = new UnsafeRow(aggregationBufferSchema.length());
    this.emptyBufferRow.pointTo(
      this.emptyAggregationBuffer, Platform.BYTE_ARRAY_OFFSET, this.emptyAggregationBuffer.length);

    // Register a cleanup task with TaskContext to ensure that memory is guaranteed to be freed at
    // the end of the task. This is necessary to avoid memory leaks in when the downstream operator
    // does not fully consume the aggregation map's output (e.g. aggregate followed by limit).
    taskContext.addTaskCompletionListener(context -> {
      free();
    });
  }

  /**
   * Return the aggregation buffer for the current group. For efficiency, all calls to this method
   * return the same object. If additional memory could not be allocated, then this method will
   * signal an error by returning null.
   */
  public UnsafeRow getAggregationBuffer(InternalRow groupingKey) {
    final UnsafeRow unsafeGroupingKeyRow = this.groupingKeyProjection.apply(groupingKey);

    return getAggregationBufferFromUnsafeRow(unsafeGroupingKeyRow);
  }

  public UnsafeRow getAggregationBufferFromUnsafeRow(UnsafeRow key) {
    return keyOperations == null ?
      getAggregationBufferFromUnsafeRow(key, key.hashCode()) :
      getAggregationBufferFromLocation(key, map.lookup(
        key.getBaseObject(),
        key.getBaseOffset(),
        key.getSizeInBytes()));
  }

  public UnsafeRow getAggregationBufferFromUnsafeRow(UnsafeRow key, int hash) {
    // Probe our map using the serialized key
    final BytesToBytesMap.Location loc = map.lookup(
      key.getBaseObject(),
      key.getBaseOffset(),
      key.getSizeInBytes(),
      hash);
    return getAggregationBufferFromLocation(key, loc);
  }

  private UnsafeRow getAggregationBufferFromLocation(
      UnsafeRow key, BytesToBytesMap.Location loc) {
    if (!loc.isDefined()) {
      // This is the first time that we've seen this grouping key, so we'll insert a copy of the
      // empty aggregation buffer into the map:
      boolean putSucceeded = loc.append(
        key.getBaseObject(),
        key.getBaseOffset(),
        key.getSizeInBytes(),
        emptyAggregationBuffer,
        Platform.BYTE_ARRAY_OFFSET,
        emptyAggregationBuffer.length
      );
      if (!putSucceeded) {
        return null;
      }
    }

    currentLocation = loc;
    // a key that was pending is not the one to replace the buffer of any more
    pendingKey = null;
    // Reset the pointer to point to the value that we just stored or looked up:
    currentAggregationBuffer.pointTo(
      loc.getValueBase(),
      loc.getValueOffset(),
      loc.getValueLength()
    );
    return currentAggregationBuffer;
  }

  /**
   * Like `getAggregationBufferFromUnsafeRow`, for aggregates that replace their buffer (see
   * {@link #replaceAggregationBuffer}): a group that is not in the map yet is not inserted with an
   * empty buffer that the first row would replace by a record of its own, the empty buffer is
   * returned and the group is inserted by the replacement. Hence the first row of every group
   * must replace the empty buffer.
   * <p>
   * The row returned for a key that is not in the map yet is the empty buffer, shared by all such
   * keys: it is read-only, it must not be written through.
   * </p>
   */
  public UnsafeRow getAggregationBufferForReplace(UnsafeRow key) {
    return getAggregationBufferForReplace(key, key.hashCode());
  }

  public UnsafeRow getAggregationBufferForReplace(UnsafeRow key, int hash) {
    final BytesToBytesMap.Location loc = keyOperations == null ?
      map.lookup(key.getBaseObject(), key.getBaseOffset(), key.getSizeInBytes(), hash) :
      map.lookup(key.getBaseObject(), key.getBaseOffset(), key.getSizeInBytes());
    currentLocation = loc;
    if (!loc.isDefined()) {
      pendingKey = key;
      return emptyBufferRow;
    }
    pendingKey = null;
    currentAggregationBuffer.pointTo(
      loc.getValueBase(),
      loc.getValueOffset(),
      loc.getValueLength()
    );
    return currentAggregationBuffer;
  }

  /**
   * Whether the last {@link #getAggregationBufferForReplace} found no group for its key, so that
   * the buffer it returned is the empty one and the next replacement inserts the group.
   */
  public boolean hasPendingKey() {
    return pendingKey != null;
  }

  private static final long MIN_DEAD_BYTES_TO_SPILL = 16L << 20;

  private boolean isMostlyDead() {
    final long dead = map.getDeadRecordBytes();
    return dead >= MIN_DEAD_BYTES_TO_SPILL && 2 * dead > map.getTotalMemoryConsumption();
  }

  /**
   * Replaces the aggregation buffer that the last call of one of the `getAggregationBuffer*`
   * methods returned by `newBuffer`. This is how aggregation buffers with variable-length fields
   * are updated, as such fields cannot be changed in place: the buffer is overwritten when the
   * sizes match, otherwise a new record is stored and the previous one is dropped (see
   * {@link BytesToBytesMap.Location#replaceValue}). It must be called before any other lookup.
   *
   * @return the current aggregation buffer, now holding the content of `newBuffer`, or null if
   *         memory could not be acquired or most of the map is made of replaced buffers, in which
   *         case the buffer is unchanged and spilling the map frees the memory.
   */
  public UnsafeRow replaceAggregationBuffer(UnsafeRow newBuffer) {
    final BytesToBytesMap.Location loc = currentLocation;
    if (pendingKey != null) {
      final UnsafeRow key = pendingKey;
      if (!loc.append(
          key.getBaseObject(), key.getBaseOffset(), key.getSizeInBytes(),
          newBuffer.getBaseObject(), newBuffer.getBaseOffset(), newBuffer.getSizeInBytes())) {
        return null;
      }
      pendingKey = null;
    } else {
      // A buffer of another size leaves a dead record behind, which is only reclaimed when the map
      // is spilled. Ask for the spill when more than half of the map is dead (and it is not a
      // small map), instead of growing with the history of the replacements.
      if (newBuffer.getSizeInBytes() != loc.getValueLength() && isMostlyDead()) {
        return null;
      }
      if (!loc.replaceValue(
          newBuffer.getBaseObject(), newBuffer.getBaseOffset(), newBuffer.getSizeInBytes())) {
        return null;
      }
    }
    currentAggregationBuffer.pointTo(
      loc.getValueBase(),
      loc.getValueOffset(),
      loc.getValueLength()
    );
    return currentAggregationBuffer;
  }

  /**
   * Returns an iterator over the keys and values in this map. This uses destructive iterator of
   * BytesToBytesMap. So it is illegal to call any other method on this map after `iterator()` has
   * been called.
   *
   * For efficiency, each call returns the same object.
   */
  public KVIterator<UnsafeRow, UnsafeRow> iterator() {
    return new KVIterator<UnsafeRow, UnsafeRow>() {

      private final BytesToBytesMap.MapIterator mapLocationIterator =
        map.destructiveIterator();
      private final UnsafeRow key = new UnsafeRow(groupingKeySchema.length());
      private final UnsafeRow value = new UnsafeRow(aggregationBufferSchema.length());

      @Override
      public boolean next() {
        if (mapLocationIterator.hasNext()) {
          final BytesToBytesMap.Location loc = mapLocationIterator.next();
          key.pointTo(
            loc.getKeyBase(),
            loc.getKeyOffset(),
            loc.getKeyLength()
          );
          value.pointTo(
            loc.getValueBase(),
            loc.getValueOffset(),
            loc.getValueLength()
          );
          return true;
        } else {
          return false;
        }
      }

      @Override
      public UnsafeRow getKey() {
        return key;
      }

      @Override
      public UnsafeRow getValue() {
        return value;
      }

      @Override
      public void close() {
        // Do nothing.
      }
    };
  }

  /**
   * Return the peak memory used so far, in bytes.
   */
  public long getPeakMemoryUsedBytes() {
    return map.getPeakMemoryUsedBytes();
  }

  /**
   * Free the memory associated with this map. This is idempotent and can be called multiple times.
   */
  public void free() {
    map.free();
  }

  /**
   * Gets the average number of hash probes per key lookup in the underlying `BytesToBytesMap`.
   */
  public double getAvgHashProbesPerKey() {
    return map.getAvgHashProbesPerKey();
  }

  /**
   * Returns the number of distinct keys currently stored in the underlying `BytesToBytesMap`.
   * Used by adaptive partial aggregation to estimate the pre-shuffle reduction ratio.
   */
  public int getNumKeys() {
    return map.numKeys();
  }

  /** Returns whether two grouping keys are semantically equal. */
  public boolean keysEqual(UnsafeRow left, UnsafeRow right) {
    return keyOperations == null ? left.equals(right) : keyOperations.areEqual(left, right);
  }

  /**
   * Sorts the map's records by key in place, in memory, and returns an iterator over them, or null
   * if the map has no room to sort its records without allocating memory. The map is freed when
   * the iterator is closed or exhausted and must not be used until then. Nothing is spilled.
   */
  @Nullable
  public KVIterator<UnsafeRow, UnsafeRow> inMemorySortedIterator() {
    return UnsafeKVExternalSorter.inMemorySortedIterator(
      groupingKeySchema, aggregationBufferSchema, map);
  }

  /**
   * Sorts the map's records in place, spill them to disk, and returns an [[UnsafeKVExternalSorter]]
   *
   * Note that the map will be reset for inserting new records, and the returned sorter can NOT be
   * used to insert records.
   */
  public UnsafeKVExternalSorter destructAndCreateExternalSorter() throws IOException {
    return new UnsafeKVExternalSorter(
      groupingKeySchema,
      aggregationBufferSchema,
      SparkEnv.get().blockManager(),
      SparkEnv.get().serializerManager(),
      map.getPageSizeBytes(),
      (int) SparkEnv.get().conf().get(
        package$.MODULE$.SHUFFLE_SPILL_NUM_ELEMENTS_FORCE_SPILL_THRESHOLD()),
      (long) SparkEnv.get().conf().get(
        package$.MODULE$.SHUFFLE_SPILL_MAX_SIZE_FORCE_SPILL_THRESHOLD()),
      map);
  }
}
