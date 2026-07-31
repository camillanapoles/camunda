/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.exporter.rdbms.replication;

import io.camunda.db.rdbms.read.replication.ReplicationLagProvider;
import io.camunda.db.rdbms.read.replication.ReplicationLagStatus;
import io.camunda.db.rdbms.write.RdbmsWriterMetrics;
import io.camunda.exporter.rdbms.ExporterConfiguration.ReplicationConfiguration;
import io.camunda.zeebe.exporter.api.context.Controller;
import io.camunda.zeebe.exporter.api.context.ScheduledTask;
import io.camunda.zeebe.util.VisibleForTesting;
import java.time.Duration;
import java.time.InstantSource;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The TimeMonitoringReplicationController monitors the replication lag reported directly by the
 * database (in milliseconds) and applies backpressure whenever the lag exceeds a configured
 * threshold. Unlike {@link LsnReplicationController}, this controller does <em>not</em> track
 * log-sequence numbers, only a per-replica lag figure. This works for any {@link
 * io.camunda.db.rdbms.read.replication.ReplicationLagProvider}, including one derived from an
 * LSN-capable database via {@code LsnBackedReplicationLagProvider}.
 *
 * <p>Knowing that the database is <em>currently</em> reporting an acceptable lag says nothing about
 * whether a position flushed just now has actually reached a replica — the reported lag only tells
 * us how far behind the replica's applied stream is, i.e. that everything flushed more than {@code
 * lag} ago is presumably there. So, similar to {@link LsnReplicationController}, every flushed
 * position is remembered together with the time it was flushed; on each check, only positions old
 * enough to be covered by the current lag are acknowledged.
 *
 * <p>Behaviour:
 *
 * <ul>
 *   <li>On each flush the position is enqueued together with the flush time.
 *   <li>A periodic check queries the database for per-replica lag values.
 *   <li>Any queued position flushed longer ago than the current maximum replica lag is presumed
 *       replicated; the highest such position is acknowledged to the {@link Controller}.
 *   <li>If the maximum lag across all replicas exceeds {@code maxLag} <em>or</em> fewer than {@code
 *       minSyncReplicas} replicas are connected, the exporter is paused: {@link
 *       #isReplicationInSync()} returns {@code false}, causing {@link
 *       io.camunda.exporter.rdbms.RdbmsExporter#export} to throw an {@link
 *       io.camunda.zeebe.exporter.api.ExporterException} which triggers flow-control backpressure.
 *       This is independent of whether positions are being acknowledged.
 * </ul>
 */
public class TimeMonitoringReplicationController implements ReplicationController {

  private static final Logger LOG =
      LoggerFactory.getLogger(TimeMonitoringReplicationController.class);

  private final ReplicationLagProvider statusProvider;
  private final Controller controller;
  private final ReplicationConfiguration config;
  private final int partitionId;
  private final InstantSource clock;
  private final long queueDebounceMillis;
  private final RdbmsWriterMetrics metrics;

  private final BlockingQueue<LagPositionEntry> pendingEntries;
  private final AtomicLong latestFlushedPosition = new AtomicLong(-1);
  private final AtomicLong acknowledgedPosition = new AtomicLong(-1);
  private final AtomicBoolean paused = new AtomicBoolean(false);
  private long lastAdded = Long.MIN_VALUE;

  private volatile ScheduledTask replicationCheckTask;

  public TimeMonitoringReplicationController(
      final Controller controller,
      final ReplicationLagProvider statusProvider,
      final ReplicationConfiguration config,
      final int partitionId,
      final InstantSource clock,
      final RdbmsWriterMetrics metrics) {
    this.statusProvider = statusProvider;
    this.controller = controller;
    this.config = config;
    this.partitionId = partitionId;
    this.clock = clock;
    this.metrics = metrics;

    queueDebounceMillis = config.getQueueDebounceTime().toMillis();
    pendingEntries = new ArrayBlockingQueue<>(config.getQueueCapacity());
    replicationCheckTask =
        controller.scheduleCancellableTask(config.getPollingInterval(), this::checkReplication);
  }

  /**
   * Records the latest flushed position, together with the time it was flushed. The position will
   * be acknowledged to the broker once a subsequent replication check determines it is old enough
   * to be covered by the current replication lag.
   *
   * <p>Entries within {@code queueDebounceTime} of the last queued one are coalesced: the position
   * is still recorded for metrics, but no new queue entry is added, since a position that recent
   * will be confirmed alongside (or shortly after) the previous entry anyway.
   */
  @Override
  public void onFlush(final long exporterPosition) {
    latestFlushedPosition.set(exporterPosition);
    final long now = clock.millis();

    if (queueDebounceMillis > 0
        && !pendingEntries.isEmpty()
        && now - lastAdded < queueDebounceMillis) {
      LOG.debug(
          "[RDBMS Exporter P{}] Debouncing flush (position={}), last added {} ms ago",
          partitionId,
          exporterPosition,
          now - lastAdded);
      return;
    }

    if (!pendingEntries.offer(new LagPositionEntry(exporterPosition, now))) {
      // it's fine to just drop. When we are able to compact, when we export a new entry it will
      // be added. If the queue is not full for too much it's not a problem, otherwise we will
      // just hit the max_lag bound.
      LOG.warn(
          "[RDBMS Exporter P{}] Replication queue is full, dropping position entry (position={})",
          partitionId,
          exporterPosition);
    } else {
      lastAdded = now;
    }
  }

  @Override
  public boolean isReplicationInSync() {
    return !paused.get();
  }

  /**
   * Queries the database for the current per-replica replication lag, acknowledges every queued
   * position old enough to be covered by that lag, and updates the paused state accordingly.
   */
  @VisibleForTesting
  void checkReplication() {
    try {
      final List<ReplicationLagStatus> statuses = statusProvider.getReplicationStatuses();
      final int connectedReplicas = statuses.size();
      final boolean quorumNotMet = connectedReplicas < config.getMinSyncReplicas();

      final Duration maxReplicaLag = computeMaxReplicaLag(statuses);
      final LagPositionEntry confirmedEntry =
          quorumNotMet ? null : removeConfirmedEntries(maxReplicaLag);

      final boolean lagExceeded = maxReplicaLag.compareTo(config.getMaxLag()) > 0;
      updatePausedState(
          config.isPauseOnMaxLagExceeded() && (lagExceeded || quorumNotMet),
          maxReplicaLag,
          connectedReplicas);

      if (confirmedEntry != null) {
        acknowledgedPosition.set(confirmedEntry.position());
        LOG.info(
            "[RDBMS Exporter P{}] Acknowledging position {} (replication lag: {}, replicas: {})",
            partitionId,
            confirmedEntry.position(),
            maxReplicaLag,
            connectedReplicas);
        controller.updateLastExportedRecordPosition(confirmedEntry.position());
      }

      metrics.recordReplicationStatus(
          statuses, paused.get(), latestFlushedPosition.get(), acknowledgedPosition.get());
    } catch (final Exception e) {
      LOG.error(
          "[RDBMS Exporter P{}] Error while checking replication lag, will retry after {}",
          partitionId,
          config.getPollingInterval(),
          e);
    } finally {
      if (replicationCheckTask != null) {
        replicationCheckTask =
            controller.scheduleCancellableTask(config.getPollingInterval(), this::checkReplication);
      }
    }
  }

  /**
   * Removes every queued entry flushed longer ago than {@code maxReplicaLag}, i.e. old enough to be
   * covered by the currently reported replication lag.
   *
   * @param maxReplicaLag the maximum replication lag currently reported across all replicas
   * @return the highest-position entry removed, or {@code null} if none was confirmed
   */
  @VisibleForTesting
  LagPositionEntry removeConfirmedEntries(final Duration maxReplicaLag) {
    final long safeBeforeMs = clock.millis() - maxReplicaLag.toMillis();
    LagPositionEntry lastConfirmedEntry = null;
    LagPositionEntry entry;
    long newAcknowledgedPosition = acknowledgedPosition.get();
    while ((entry = pendingEntries.peek()) != null) {
      if (entry.enqueueTimeMs() > safeBeforeMs) {
        break;
      }
      newAcknowledgedPosition = entry.position();
      lastConfirmedEntry = pendingEntries.poll();
    }
    if (newAcknowledgedPosition > acknowledgedPosition.get()) {
      return lastConfirmedEntry;
    }
    return null;
  }

  /**
   * Computes the maximum replication lag reported across all replicas. Returns {@link
   * Duration#ZERO} when no replicas are connected.
   */
  @VisibleForTesting
  Duration computeMaxReplicaLag(final List<ReplicationLagStatus> statuses) {
    return statuses.stream()
        .mapToLong(s -> s.replicationLagMs() != null ? s.replicationLagMs() : 0L)
        .max()
        .stream()
        .mapToObj(Duration::ofMillis)
        .findFirst()
        .orElse(Duration.ZERO);
  }

  private void updatePausedState(
      final boolean shouldPause, final Duration maxLag, final int connectedReplicas) {
    final boolean wasPaused = paused.getAndSet(shouldPause);
    if (shouldPause && !wasPaused) {
      LOG.warn(
          "[RDBMS Exporter P{}] Pausing exporter: replication lag ({}) exceeded maxLag ({}) "
              + "or quorum not met ({}/{} replicas)",
          partitionId,
          maxLag,
          config.getMaxLag(),
          connectedReplicas,
          config.getMinSyncReplicas());
    } else if (!shouldPause && wasPaused) {
      LOG.info(
          "[RDBMS Exporter P{}] Resuming exporter: replication lag ({}) within maxLag ({}) "
              + "and quorum met ({}/{} replicas)",
          partitionId,
          maxLag,
          config.getMaxLag(),
          connectedReplicas,
          config.getMinSyncReplicas());
    }
  }

  @Override
  public void close() throws Exception {
    replicationCheckTask.cancel();
    replicationCheckTask = null;
  }

  /**
   * An entry linking a flushed exporter position to the time it was flushed.
   *
   * @param position the exporter position
   * @param enqueueTimeMs the instant in ms when the position was flushed
   */
  record LagPositionEntry(long position, long enqueueTimeMs) {}
}
