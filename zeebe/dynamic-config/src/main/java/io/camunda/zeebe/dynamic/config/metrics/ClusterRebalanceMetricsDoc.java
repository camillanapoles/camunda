/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.dynamic.config.metrics;

import io.camunda.zeebe.util.micrometer.ExtendedMeterDocumentation;
import io.camunda.zeebe.util.micrometer.PartitionKeyNames;
import io.micrometer.common.docs.KeyName;
import io.micrometer.core.instrument.Meter.Type;

/**
 * What the rebalancing coordinator reports about a cluster-wide rebalance. Only the coordinating
 * member publishes these, so a rebalance shows up once for the cluster rather than once per member.
 * The per-partition side of a transfer is reported by the partition's leader instead.
 */
@SuppressWarnings("NullableProblems")
public enum ClusterRebalanceMetricsDoc implements ExtendedMeterDocumentation {
  /**
   * How balanced the cluster is: the fraction of partitions led by the leader the coordinator wants
   * them led by, where {@code 1.0} is fully balanced. Reported against the most recent rebalance,
   * so it moves as that rebalance transfers leadership.
   */
  REBALANCE_RATIO {
    @Override
    public String getName() {
      return "zeebe.cluster.rebalance.ratio";
    }

    @Override
    public Type getType() {
      return Type.GAUGE;
    }

    @Override
    public String getDescription() {
      return "Fraction of partitions led by their desired leader, where 1.0 is fully balanced";
    }
  },

  /** How long a whole cluster-wide rebalance took, tagged by how it ended. */
  REBALANCE_ELAPSED {
    @Override
    public String getBaseUnit() {
      return "ms";
    }

    @Override
    public String getName() {
      return "zeebe.cluster.rebalance.elapsed";
    }

    @Override
    public Type getType() {
      return Type.TIMER;
    }

    @Override
    public String getDescription() {
      return "Duration of a cluster-wide rebalance, by how it ended";
    }

    @Override
    public KeyName[] getKeyNames() {
      return new KeyName[] {ClusterRebalanceKeyNames.RESULT};
    }
  },

  /**
   * Where the rebalance has got to with one partition: {@code 1} for the state it is in and {@code
   * 0} for every other, so exactly one series per partition is set at a time.
   */
  PARTITION_STATE {
    @Override
    public String getName() {
      return "zeebe.cluster.rebalance.partition.state";
    }

    @Override
    public Type getType() {
      return Type.GAUGE;
    }

    @Override
    public String getDescription() {
      return "1 for the state the rebalance has reached with a partition, 0 for every other";
    }

    @Override
    public KeyName[] getKeyNames() {
      return new KeyName[] {
        PartitionKeyNames.PARTITION,
        PartitionKeyNames.PHYSICAL_TENANT,
        ClusterRebalanceKeyNames.STATE
      };
    }
  },

  /** How many of a partition group's partitions the rebalance has still to resolve. */
  PARTITIONS_PENDING {
    @Override
    public String getName() {
      return "zeebe.cluster.rebalance.partition.pending";
    }

    @Override
    public Type getType() {
      return Type.GAUGE;
    }

    @Override
    public String getDescription() {
      return "Number of partitions the rebalance has still to resolve";
    }

    @Override
    public KeyName[] getKeyNames() {
      return new KeyName[] {PartitionKeyNames.PHYSICAL_TENANT};
    }
  };

  public enum ClusterRebalanceKeyNames implements KeyName {
    /** How a whole rebalance ended. */
    RESULT {
      @Override
      public String asString() {
        return "result";
      }
    },

    /** Where a rebalance has got to with one partition. */
    STATE {
      @Override
      public String asString() {
        return "state";
      }
    }
  }
}
