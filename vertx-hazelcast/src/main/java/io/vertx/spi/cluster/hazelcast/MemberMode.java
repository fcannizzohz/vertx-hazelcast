/*
 * Copyright (c) 2026 Contributors to the Eclipse Foundation
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License 2.0 which is available at
 * http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
 * which is available at https://www.apache.org/licenses/LICENSE-2.0.
 *
 * SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
 */

package io.vertx.spi.cluster.hazelcast;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import io.vertx.core.VertxException;
import io.vertx.core.internal.logging.Logger;
import io.vertx.core.internal.logging.LoggerFactory;

import java.util.UUID;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

final class MemberMode implements HazelcastMode {

  private static final Logger log = LoggerFactory.getLogger(MemberMode.class);

  private final HazelcastInstance supplied;
  private HazelcastInstance instance;
  private Config config;
  private String nodeId;

  MemberMode(HazelcastInstance supplied) {
    this.supplied = supplied;
  }

  Config config() {
    return config;
  }

  void configure(Config config) {
    this.config = config;
  }

  @Override
  public HazelcastInstance start(HazelcastClusterManager manager) {
    if (supplied != null) {
      nodeId = supplied.getCluster().getLocalMember().getAttribute(HazelcastClusterManager.NODE_ID_ATTRIBUTE);
      if (nodeId == null) {
        throw new VertxException("Vert.x node id not defined in Hazelcast member attributes", true);
      }
      instance = supplied;
    } else {
      if (config == null) {
        config = manager.loadConfig();
        if (config == null) {
          log.warn("Cannot find cluster configuration on 'vertx.hazelcast.config' system property, on the classpath, "
            + "or specified programmatically. Using default hazelcast configuration");
          config = new Config();
        }
      }
      config.setProperty("hazelcast.shutdownhook.enabled", "false");
      nodeId = UUID.randomUUID().toString();
      config.getMemberAttributeConfig().setAttribute(HazelcastClusterManager.NODE_ID_ATTRIBUTE, nodeId);
      instance = Hazelcast.newHazelcastInstance(config);
    }
    return instance;
  }

  @Override
  public String nodeId() {
    return nodeId;
  }

  @Override
  public void stop() {
    if (supplied != null || instance == null) return;
    var lifecycle = instance.getLifecycleService();
    boolean interrupted = false;
    try {
      while (lifecycle.isRunning()) {
        try {
          lifecycle.shutdown();
        } catch (RejectedExecutionException ignore) {
          log.debug("Rejected execution of the shutdown operation, retrying");
        }
        if (lifecycle.isRunning()) {
          LockSupport.parkNanos(this, TimeUnit.MILLISECONDS.toNanos(1));
          if (Thread.interrupted()) interrupted = true;
        }
      }
    } finally {
      if (interrupted) Thread.currentThread().interrupt();
    }
  }

  @Override
  public String clusterHost() {
    if (supplied != null) return null;
    String host = System.getProperty("hazelcast.local.localAddress");
    if (host != null) return host;
    return config.getNetworkConfig().getPublicAddress() == null
      ? instance.getCluster().getLocalMember().getAddress().getHost() : null;
  }

  @Override
  public String clusterPublicHost() {
    if (supplied != null) return null;
    String host = System.getProperty("hazelcast.local.publicAddress");
    return host != null ? host : config.getNetworkConfig().getPublicAddress();
  }
}
