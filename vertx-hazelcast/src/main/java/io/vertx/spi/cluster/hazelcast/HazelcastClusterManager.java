/*
 * Copyright (c) 2011-2026 The original author or authors
 * ------------------------------------------------------
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Eclipse Public License v1.0
 * and Apache License v2.0 which accompanies this distribution.
 *
 *     The Eclipse Public License is available at
 *     http://www.eclipse.org/legal/epl-v10.html
 *
 *     The Apache License v2.0 is available at
 *     http://www.opensource.org/licenses/apache2.0.php
 *
 * You may elect to redistribute this code under either of these licenses.
 */

package io.vertx.spi.cluster.hazelcast;

import com.hazelcast.cluster.MembershipEvent;
import com.hazelcast.cluster.MembershipListener;
import com.hazelcast.config.Config;
import com.hazelcast.config.NetworkConfig;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.LifecycleEvent;
import com.hazelcast.core.LifecycleListener;
import com.hazelcast.map.IMap;
import io.netty.util.internal.PlatformDependent;
import io.vertx.core.Completable;
import io.vertx.core.Vertx;
import io.vertx.core.VertxException;
import io.vertx.core.internal.VertxInternal;
import io.vertx.core.internal.logging.Logger;
import io.vertx.core.internal.logging.LoggerFactory;
import io.vertx.core.shareddata.AsyncMap;
import io.vertx.core.shareddata.Counter;
import io.vertx.core.shareddata.Lock;
import io.vertx.core.spi.cluster.*;
import io.vertx.spi.cluster.hazelcast.impl.*;
import io.vertx.spi.cluster.hazelcast.spi.HazelcastObjectProvider;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * A cluster manager that uses Hazelcast
 *
 * @author <a href="http://tfox.org">Tim Fox</a>
 */
public class HazelcastClusterManager implements ClusterManager, MembershipListener, LifecycleListener {

  private static final Logger log = LoggerFactory.getLogger(HazelcastClusterManager.class);

  static final String NODE_ID_ATTRIBUTE = "__vertx.nodeId";

  private VertxInternal vertx;

  private HazelcastInstance hazelcast;
  private HazelcastObjectProvider objectProvider;
  private volatile String nodeId;
  private NodeInfo nodeInfo;
  private SubsMapHelper subsMapHelper;
  private IMap<String, HazelcastNodeInfo> nodeInfoMap;
  private UUID membershipListenerId;
  private UUID lifecycleListenerId;
  private Set<String> nodeIds = new HashSet<>();

  private NodeListener nodeListener;
  private RegistrationListener registrationListener;
  private volatile boolean active;

  private final MemberMode mode;
  private final NodeRegistry registry = new NodeRegistry();
  private final Object registrationLock = new Object();
  private final HazelcastInstance suppliedMember;

  private ExecutorService lockReleaseExec;
  private ExecutorService eventExecutor;

  /**
   * Constructor - gets config from classpath
   */
  public HazelcastClusterManager() {
    this((HazelcastInstance) null, null);
  }

  private HazelcastClusterManager(HazelcastInstance instance, Config config) {
    this.suppliedMember = instance;
    this.hazelcast = instance;
    this.mode = new MemberMode(instance);
    mode.configure(config);
    ServiceLoader<HazelcastObjectProvider> loader = ServiceLoader.load(HazelcastObjectProvider.class);
    Iterator<HazelcastObjectProvider> it = loader.iterator();
    while (it.hasNext()) {
      objectProvider = it.next();
    }
    if (objectProvider == null) {
      objectProvider = new HazelcastObjectProviderImpl();
    }
  }

  /**
   * Constructor - config supplied
   *
   * @param conf Hazelcast config, not null
   */
  public HazelcastClusterManager(Config conf) {
    this(null, Objects.requireNonNull(conf, "The Hazelcast config cannot be null."));
  }

  public HazelcastClusterManager(HazelcastInstance instance) {
    this(Objects.requireNonNull(instance, "The Hazelcast instance cannot be null."), null);
  }

  @Override
  public void init(Vertx vertx) {
    this.vertx = (VertxInternal) vertx;
  }

  @Override
  public void join(Completable<Void> promise) {
    vertx.<Void>executeBlocking(() -> {
      if (!active) {
        try {
          active = true;

          lockReleaseExec = Executors.newCachedThreadPool(r -> new Thread(r, "vertx-hazelcast-service-release-lock-thread"));

          eventExecutor = Executors.newSingleThreadExecutor(r -> {
            Thread thread = new Thread(r, "vertx-hazelcast-service-event-thread");
            thread.setDaemon(true);
            return thread;
          });

          hazelcast = mode.start(this);
          nodeId = mode.nodeId();

          Module hzMod = NetworkConfig.class.getModule();
          if (PlatformDependent.isOsx() && hzMod.isNamed()) {
            NetworkConfig cfg = hazelcast.getConfig().getNetworkConfig();
            if (cfg.getJoin().getMulticastConfig().isEnabled()) {
              throw new VertxException("Hazelcast detected on module path multicast join not supported on Mac");
            }
          }

          subsMapHelper = new SubsMapHelper(hazelcast, registrationListener);

          lifecycleListenerId = hazelcast.getLifecycleService().addLifecycleListener(this);

          nodeInfoMap = hazelcast.getMap("__vertx.nodeInfo");
          registry.joined(this);
          membershipListenerId = hazelcast.getCluster().addMembershipListener(this);
          if (suppliedMember != null) registry.memberRejoining(this);
          runClusterEvent(() -> registry.refreshNodes(this));

          objectProvider.onJoin(vertx, new ConversionUtils(), hazelcast, lockReleaseExec);
        } catch (Throwable failure) {
          rollbackJoin(failure);
          throw failure;
        }

      }
      return null;
    }).onComplete(promise);
  }

  private void rollbackJoin(Throwable failure) {
    synchronized (registrationLock) {
      active = false;
    }
    cleanupFailedJoin(failure, () -> registry.leaving(this));
    if (membershipListenerId != null) {
      cleanupFailedJoin(failure, () -> hazelcast.getCluster().removeMembershipListener(membershipListenerId));
    }
    if (lifecycleListenerId != null) {
      cleanupFailedJoin(failure, () -> hazelcast.getLifecycleService().removeLifecycleListener(lifecycleListenerId));
    }
    boolean interrupted = shutdownEventExecutor();
    if (lockReleaseExec != null) cleanupFailedJoin(failure, lockReleaseExec::shutdownNow);
    if (subsMapHelper != null) cleanupFailedJoin(failure, subsMapHelper::close);
    cleanupFailedJoin(failure, mode::stop);
    hazelcast = suppliedMember;
    membershipListenerId = null;
    lifecycleListenerId = null;
    eventExecutor = null;
    lockReleaseExec = null;
    subsMapHelper = null;
    nodeInfoMap = null;
    nodeId = null;
    if (interrupted) Thread.currentThread().interrupt();
  }

  private static void cleanupFailedJoin(Throwable failure, Runnable cleanup) {
    try {
      cleanup.run();
    } catch (Throwable cleanupFailure) {
      if (cleanupFailure != failure) failure.addSuppressed(cleanupFailure);
    }
  }

  @Override
  public String getNodeId() {
    return nodeId;
  }

  @Override
  public List<String> getNodes() {
    return registry.getNodes(this);
  }

  @Override
  public void registrationListener(RegistrationListener listener) {
    this.registrationListener = listener;
  }

  @Override
  public void nodeListener(NodeListener listener) {
    this.nodeListener = listener;
  }

  @Override
  public void setNodeInfo(NodeInfo nodeInfo, Completable<Void> promise) {
    synchronized (this) {
      this.nodeInfo = nodeInfo;
    }
    HazelcastNodeInfo value = wrapNodeInfo(nodeInfo);
    vertx.<Void>executeBlocking(() -> {
      synchronized (registrationLock) {
        if (!active) throw new VertxException("Cluster manager is no longer active");
        nodeInfoMap.put(nodeId, value);
      }
      return null;
    }, false).onComplete(promise);
  }

  private HazelcastNodeInfo wrapNodeInfo(NodeInfo nodeInfo) {
    return new HazelcastNodeInfo(nodeInfo);
  }

  @Override
  public synchronized NodeInfo getNodeInfo() {
    return nodeInfo;
  }

  @Override
  public void getNodeInfo(String nodeId, Completable<NodeInfo> promise) {
    vertx.executeBlocking(() -> {
      HazelcastNodeInfo value = nodeInfoMap.get(nodeId);
      if (value != null) {
        return value.unwrap();
      } else {
        throw new VertxException("Not a member of the cluster", true);
      }
    }, false).onComplete(promise);
  }

  @Override
  public <K, V> void getAsyncMap(String name, Completable<AsyncMap<K, V>> promise) {
    promise.succeed(objectProvider.getAsyncMap(name));
  }

  @Override
  public <K, V> Map<K, V> getSyncMap(String name) {
    return objectProvider.getSyncMap(name);
  }

  @Override
  public void getLockWithTimeout(String name, long timeout, Completable<Lock> promise) {
    vertx.executeBlocking(() -> objectProvider.getLockWithTimeout(name, timeout), false)
      .onComplete(promise);
  }

  @Override
  public void getCounter(String name, Completable<Counter> promise) {
    promise.succeed(objectProvider.createCounter(name));
  }

  @Override
  public void leave(Completable<Void> promise) {
    vertx.<Void>executeBlocking(() -> {
      synchronized (registrationLock) {
        if (!active) return null;
        active = false;
      }
      boolean interrupted = false;
      try {
        hazelcast.getCluster().removeMembershipListener(membershipListenerId);
        hazelcast.getLifecycleService().removeLifecycleListener(lifecycleListenerId);
        registry.leaving(this);
        interrupted = shutdownEventExecutor();
        lockReleaseExec.shutdown();
        subsMapHelper.close();
        if (suppliedMember != null) registry.memberLeaving(this);
        registry.cleanup(this);
      } finally {
        try {
          mode.stop();
        } finally {
          if (interrupted) Thread.currentThread().interrupt();
        }
      }
      return null;
    }).onComplete(promise);
  }

  private boolean shutdownEventExecutor() {
    if (eventExecutor == null) return false;
    boolean interrupted = false;
    eventExecutor.shutdown();
    while (!eventExecutor.isTerminated()) {
      try {
        if (!eventExecutor.awaitTermination(10, TimeUnit.SECONDS)) {
          log.warn("Waiting for in-flight cluster events before removing this node's registration");
        }
      } catch (InterruptedException e) {
        // Cleanup must not race an in-flight callback, including on an externally owned member.
        interrupted = true;
      }
    }
    return interrupted;
  }

  @Override
  public void memberAdded(MembershipEvent event) {
    registry.memberAdded(this, event.getMember());
  }

  @Override
  public void memberRemoved(MembershipEvent event) {
    registry.memberRemoved(this, event.getMember());
  }

  void handleMemberAdded(String nid) {
    try {
      synchronized (this) {
        if (!active) {
          return;
        }
        if (nodeListener != null && !nodeIds.add(nid)) return;
      }
      if (nodeListener != null) {
        nodeListener.nodeAdded(nid);
      }
    } catch (Throwable t) {
      log.error("Failed to handle memberAdded", t);
    }
  }

  void executeClusterEvent(Runnable action) {
    ExecutorService executor = eventExecutor;
    if (!active || executor == null) return;
    try {
      executor.execute(() -> {
        if (active) action.run();
      });
    } catch (RejectedExecutionException ignore) {
    }
  }

  /**
   * Run an action on the cluster event thread and wait for it. Unlike {@link #executeClusterEvent(Runnable)}, an action
   * that will not run (inactive manager, executor shut down) fails the call instead of being dropped silently.
   */
  void runClusterEvent(Runnable action) {
    CompletableFuture<Void> done = new CompletableFuture<>();
    ExecutorService executor = eventExecutor;
    if (!active || executor == null) throw new VertxException("Cluster manager is not active", true);
    try {
      executor.execute(() -> {
        if (!active) {
          done.completeExceptionally(new VertxException("Cluster manager is not active", true));
          return;
        }
        try {
          action.run();
          done.complete(null);
        } catch (Throwable failure) {
          done.completeExceptionally(failure);
        }
      });
    } catch (RejectedExecutionException failure) {
      throw new VertxException("Cluster event executor is shut down", failure);
    }
    try {
      done.join();
    } catch (CompletionException failure) {
      if (failure.getCause() instanceof RuntimeException) throw (RuntimeException) failure.getCause();
      if (failure.getCause() instanceof Error) throw (Error) failure.getCause();
      throw failure;
    }
  }

  void handleMembersRemoved(Set<String> ids) {
    try {
      synchronized (this) {
        if (!active) {
          return;
        }
      }

      cleanSubsForDepartedNodes(ids);
      // Removal/expiry already deleted the old entry. Removing it again could delete a replacement.
      synchronized (registrationLock) {
        NodeInfo currentNodeInfo;
        synchronized (this) {
          currentNodeInfo = this.nodeInfo;
        }
        if (active && currentNodeInfo != null) {
          nodeInfoMap.put(nodeId, wrapNodeInfo(currentNodeInfo));
        }
      }

      registrationListener.registrationsLost();
      republishOwnSubs();

      synchronized (this) {
        if (nodeListener != null) {
          nodeIds.removeAll(ids);
        }
      }
      if (nodeListener != null) {
        ids.forEach(nodeListener::nodeLeft);
      }
    } catch (Throwable t) {
      log.error("Failed to handle membersRemoved", t);
    }
  }

  void cleanSubs(Set<String> ids) {
    subsMapHelper.removeAllForNodes(ids);
  }

  /**
   * Cleanup is idempotent and best effort: a failure must not prevent departure notification, otherwise HA failover
   * and registration cache invalidation never happen for the departed nodes.
   */
  private void cleanSubsForDepartedNodes(Set<String> ids) {
    try {
      cleanSubs(ids);
    } catch (RuntimeException failure) {
      log.error("Failed to remove subscriptions of departed nodes " + ids
          + "; continuing with departure notification", failure);
    }
  }

  private void republishOwnSubs() {
    // Callers already run on the cluster event executor; do not let this work escape its shutdown barrier.
    subsMapHelper.republishOwnSubs();
  }

  @Override
  public void stateChanged(LifecycleEvent lifecycleEvent) {
    if (lifecycleEvent.getState() == LifecycleEvent.LifecycleState.MERGED) {
      executeClusterEvent(this::handleMerged);
    }
  }

  private void handleMerged() {
    try {
      registry.refreshNodes(this);
      Set<String> nodeIdsCopy;
      synchronized (this) {
        if (!active) {
          return;
        }
        nodeIdsCopy = new HashSet<>(nodeIds);
      }

      final Set<String> currentNodes = new HashSet<>(getNodes());

      Set<String> newNodes = new HashSet<>(currentNodes);
      newNodes.removeAll(nodeIdsCopy);

      Set<String> removedMembers = new HashSet<>(nodeIdsCopy);
      removedMembers.removeAll(currentNodes);

      if (nodeListener != null) {
        // Self notification restores HA metadata without adding ourselves to the tracked peer set.
        if (newNodes.remove(nodeId)) nodeListener.nodeAdded(nodeId);
        for (String nodeId : newNodes) {
          handleMemberAdded(nodeId);
        }
      }

      handleMembersRemoved(removedMembers);

      synchronized (this) {
        nodeIds.retainAll(currentNodes);
      }
    } catch (Throwable t) {
      log.error("Failed to handle cluster merge", t);
    }
  }

  @Override
  public boolean isActive() {
    return active;
  }

  @Override
  public void addRegistration(String address, RegistrationInfo registrationInfo, Completable<Void> promise) {
    SubsOpSerializer serializer = SubsOpSerializer.get(vertx.getOrCreateContext());
    serializer.execute(subsMapHelper::put, address, registrationInfo, promise);
  }

  @Override
  public void removeRegistration(String address, RegistrationInfo registrationInfo, Completable<Void> promise) {
    SubsOpSerializer serializer = SubsOpSerializer.get(vertx.getOrCreateContext());
    serializer.execute(subsMapHelper::remove, address, registrationInfo, promise);
  }

  @Override
  public void getRegistrations(String address, Completable<List<RegistrationInfo>> promise) {
    vertx
      .executeBlocking(() -> subsMapHelper.get(address), false)
      .onComplete(promise);
  }

  @Override
  public String clusterHost() {
    return mode.clusterHost();
  }

  @Override
  public String clusterPublicHost() {
    return mode.clusterPublicHost();
  }

  /**
   * Get the Hazelcast config.
   *
   * @return a config object
   */
  public Config getConfig() {
    return mode.config();
  }

  /**
   * Set the Hazelcast config.
   *
   * @param config a config object
   */
  public void setConfig(Config config) {
    mode.configure(config);
  }

  /**
   * Load Hazelcast config XML and transform it into a {@link Config} object.
   * The content is read from:
   * <ol>
   * <li>the location denoted by the {@code vertx.hazelcast.config} sysprop, if present, or</li>
   * <li>the {@code cluster.xml} file on the classpath, if present, or</li>
   * <li>the default config file</li>
   * </ol>
   * <p>
   * The cluster manager uses this method to load the config when the node joins the cluster, if no config was provided upon creation.
   * </p>
   * <p>
   * You may use this method to get a base config and customize it before the node joins the cluster.
   * In this case, don't forget to invoke {@link #setConfig(Config)} after you applied your changes.
   * </p>
   *
   * @return a config object
   */
  public Config loadConfig() {
    return ConfigUtil.loadConfig();
  }

  String nodeIdValue() { return nodeId; }

  IMap<String, HazelcastNodeInfo> nodeInfoMap() { return nodeInfoMap; }

  public HazelcastInstance getHazelcastInstance() {
    return hazelcast;
  }
}
