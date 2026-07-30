/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.dynamic.config.metrics;

import io.camunda.cluster.PartitionId;
import io.camunda.zeebe.dynamic.config.metrics.ClusterRebalanceMetricsDoc.ClusterRebalanceKeyNames;
import io.camunda.zeebe.dynamic.config.rebalance.PartitionRebalanceState;
import io.camunda.zeebe.dynamic.config.rebalance.RebalanceOutcome;
import io.camunda.zeebe.util.micrometer.PartitionKeyNames;
import io.camunda.zeebe.util.micrometer.StatefulGauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Map;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * What the rebalancing coordinator reports about the rebalances it runs.
 *
 * <p>Every meter is registered the first time it is set, so a member that never coordinates - which
 * is every member but one - publishes none of these, and the cluster-wide values are not confused
 * by a series per member. {@link #clear()} takes them down again when a member stops coordinating,
 * so that the value it last reported does not outlive its part in it.
 */
@NullMarked
public final class ClusterRebalanceMetrics {

  private final MeterRegistry registry;
  private final Map<RebalanceOutcome, Timer> elapsed = new EnumMap<>(RebalanceOutcome.class);
  private final Map<PartitionId, Map<PartitionRebalanceState, StatefulGauge>> partitionStates =
      new HashMap<>();
  private final Map<String, StatefulGauge> partitionsPending = new HashMap<>();

  private @Nullable StatefulGauge ratio;

  public ClusterRebalanceMetrics(final MeterRegistry registry) {
    this.registry = registry;
  }

  public void observeElapsed(final RebalanceOutcome outcome, final Duration duration) {
    elapsed.computeIfAbsent(outcome, this::registerElapsed).record(duration);
  }

  /**
   * @param balanced the fraction of partitions led by their desired leader, {@code 1.0} if all
   */
  public void setRatio(final double balanced) {
    if (ratio == null) {
      ratio =
          StatefulGauge.builder(ClusterRebalanceMetricsDoc.REBALANCE_RATIO.getName())
              .description(ClusterRebalanceMetricsDoc.REBALANCE_RATIO.getDescription())
              .register(registry);
    }
    ratio.set(balanced);
  }

  public void setPartitionState(final PartitionId partition, final PartitionRebalanceState state) {
    final var states = partitionStates.computeIfAbsent(partition, this::registerPartitionStates);
    states.forEach((each, gauge) -> gauge.set(each == state));
  }

  public void setPartitionsPending(final String physicalTenantId, final long pending) {
    partitionsPending
        .computeIfAbsent(physicalTenantId, this::registerPartitionsPending)
        .set(pending);
  }

  /** Stops publishing altogether, for a member that is no longer the coordinator. */
  public void clear() {
    elapsed.values().forEach(registry::remove);
    elapsed.clear();
    partitionStates.values().stream()
        .flatMap(states -> states.values().stream())
        .forEach(registry::remove);
    partitionStates.clear();
    partitionsPending.values().forEach(registry::remove);
    partitionsPending.clear();
    if (ratio != null) {
      registry.remove(ratio);
      ratio = null;
    }
  }

  private Timer registerElapsed(final RebalanceOutcome outcome) {
    return Timer.builder(ClusterRebalanceMetricsDoc.REBALANCE_ELAPSED.getName())
        .description(ClusterRebalanceMetricsDoc.REBALANCE_ELAPSED.getDescription())
        .serviceLevelObjectives(ClusterRebalanceMetricsDoc.REBALANCE_ELAPSED.getTimerSLOs())
        .tag(ClusterRebalanceKeyNames.RESULT.asString(), outcome.name())
        .register(registry);
  }

  private Map<PartitionRebalanceState, StatefulGauge> registerPartitionStates(
      final PartitionId partition) {
    final Map<PartitionRebalanceState, StatefulGauge> states =
        new EnumMap<>(PartitionRebalanceState.class);
    for (final var state : PartitionRebalanceState.values()) {
      states.put(
          state,
          StatefulGauge.builder(ClusterRebalanceMetricsDoc.PARTITION_STATE.getName())
              .description(ClusterRebalanceMetricsDoc.PARTITION_STATE.getDescription())
              .tags(PartitionKeyNames.tags(partition))
              .tag(ClusterRebalanceKeyNames.STATE.asString(), state.name())
              .register(registry));
    }
    return states;
  }

  private StatefulGauge registerPartitionsPending(final String physicalTenantId) {
    return StatefulGauge.builder(ClusterRebalanceMetricsDoc.PARTITIONS_PENDING.getName())
        .description(ClusterRebalanceMetricsDoc.PARTITIONS_PENDING.getDescription())
        .tag(PartitionKeyNames.PHYSICAL_TENANT.asString(), physicalTenantId)
        .register(registry);
  }
}
