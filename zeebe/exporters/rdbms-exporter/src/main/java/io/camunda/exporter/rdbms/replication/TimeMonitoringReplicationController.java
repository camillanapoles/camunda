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
import io.camunda.zeebe.util.VisibleForTesting;
import java.time.Duration;
import java.time.InstantSource;
import java.util.List;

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
public class TimeMonitoringReplicationController
    extends AbstractReplicationController<TimeMonitoringReplicationController.LagPositionEntry> {

  private final ReplicationLagProvider statusProvider;

  public TimeMonitoringReplicationController(
      final Controller controller,
      final ReplicationLagProvider statusProvider,
      final ReplicationConfiguration config,
      final int partitionId,
      final InstantSource clock,
      final RdbmsWriterMetrics metrics) {
    super(controller, config, partitionId, clock, metrics);
    this.statusProvider = statusProvider;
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
    recordFlushedPosition(exporterPosition);
    enqueue(new LagPositionEntry(exporterPosition, clock.millis()));
  }

  /**
   * Queries the database for the current per-replica replication lag, acknowledges every queued
   * position old enough to be covered by that lag, and updates the paused state accordingly.
   */
  @Override
  protected void doCheckReplication() {
    final List<ReplicationLagStatus> statuses = statusProvider.getReplicationStatuses();
    final int connectedReplicas = statuses.size();
    final boolean quorumNotMet = connectedReplicas < config.getMinSyncReplicas();

    final Duration maxReplicaLag = computeMaxReplicaLag(statuses);
    final long safeBeforeMs = clock.millis() - maxReplicaLag.toMillis();
    final var confirmedEntry =
        quorumNotMet ? null : drainConfirmed(entry -> entry.enqueueTimeMs() <= safeBeforeMs);

    final boolean lagExceeded = maxReplicaLag.compareTo(config.getMaxLag()) > 0;
    updatePausedState(
        config.isPauseOnMaxLagExceeded() && (lagExceeded || quorumNotMet),
        maxReplicaLag,
        connectedReplicas);

    if (confirmedEntry != null) {
      acknowledge(confirmedEntry, maxReplicaLag, connectedReplicas);
    }

    recordMetrics(statuses);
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

  /**
   * An entry linking a flushed exporter position to the time it was flushed.
   *
   * @param position the exporter position
   * @param enqueueTimeMs the instant in ms when the position was flushed
   */
  record LagPositionEntry(long position, long enqueueTimeMs) implements PendingEntry {}
}
