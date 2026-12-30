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

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.map.IMap;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.VertxOptions;
import io.vertx.spi.cluster.hazelcast.HazelcastClusterManager;

import java.net.InetAddress;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

public class App {
  private static final String READ = "test.read";
  private final int ttlSeconds = positiveSetting("MAP_TTL_SECONDS");
  private final int opsPerSecond = positiveSetting("MAP_OPS_PER_SECOND");
  private final int replicas = positiveSetting("APP_REPLICAS");
  private final AtomicLong successes = new AtomicLong();
  private final AtomicLong failures = new AtomicLong();
  private final AtomicLong putErrors = new AtomicLong();
  private final AtomicLong getErrors = new AtomicLong();

  private static int positiveSetting(String name) {
    int value = Integer.parseInt(System.getenv(name));
    if (value < 1) {
      throw new IllegalArgumentException(name + " must be positive");
    }
    return value;
  }

  public static void main(String[] args) throws Exception {
    var app = new App();
    var config = new ClientConfig().setClusterName("vertx-e2e");
    config.getNetworkConfig().addAddress(args);
    var manager = new HazelcastClusterManager(config);
    var options = new VertxOptions();
    options.getEventBusOptions().setHost(InetAddress.getLocalHost().getHostAddress());

    Vertx vertx = Vertx.builder().with(options).withClusterManager(manager)
      .buildClustered().toCompletionStage().toCompletableFuture().get();
    Runtime.getRuntime().addShutdownHook(new Thread(() ->
      vertx.close().toCompletionStage().toCompletableFuture().join()));
    app.start(vertx, manager);
  }

  private void start(Vertx vertx, HazelcastClusterManager manager) throws Exception {
    IMap<String, String> map = manager.getHazelcastInstance().getMap("test");
    vertx.eventBus().<String>consumer(READ, message ->
      mapOperation(() -> map.getAsync(message.body()), getErrors).onComplete(result -> {
        if (result.succeeded()) {
          message.reply(result.result());
        } else {
          message.fail(1, result.cause().toString());
        }
      }));

    vertx.createHttpServer().requestHandler(request -> {
      request.response().putHeader("Content-Type", "text/plain; version=0.0.4")
        .end("vertx_cluster_nodes " + manager.getNodes().size() + "\n"
          + "vertx_test_success_total " + successes.get() + "\n"
          + "vertx_test_failure_total " + failures.get() + "\n"
          + "vertx_test_put_errors_total " + putErrors.get() + "\n"
          + "vertx_test_get_errors_total " + getErrors.get() + "\n");
    }).listen(Integer.getInteger("metrics.port", 8080)).toCompletionStage().toCompletableFuture().get();

    System.out.println("Started client node " + manager.getNodeId());
    // Each check issues two operations. Bound pending checks during member outages.
    long intervalMs = Math.max(1, Math.round(2000.0 * replicas / opsPerSecond));
    var inFlight = new AtomicInteger();
    vertx.setPeriodic(intervalMs, id -> {
      if (inFlight.get() < 8) {
        inFlight.incrementAndGet();
        run(vertx, map).onComplete(result -> inFlight.decrementAndGet());
      }
    });
  }

  private Future<String> mapOperation(Supplier<CompletionStage<String>> operation, AtomicLong errors) {
    // Hazelcast can reject the invocation before returning a completion stage.
    Future<String> result;
    try {
      result = Future.fromCompletionStage(operation.get());
    } catch (RuntimeException error) {
      result = Future.failedFuture(error);
    }
    return result.onFailure(error -> errors.incrementAndGet());
  }

  private Future<?> run(Vertx vertx, IMap<String, String> map) {
    // A fresh key avoids collisions across replicas. Expiry bounds the working set.
    String key = UUID.randomUUID().toString();
    String value = UUID.randomUUID().toString();
    return mapOperation(() -> map.putAsync(key, value, ttlSeconds, TimeUnit.SECONDS), putErrors)
      .compose(previous -> vertx.eventBus().<String>request(READ, key))
      .onComplete(result -> {
        if (result.succeeded() && value.equals(result.result().body())) {
          successes.incrementAndGet();
        } else {
          failures.incrementAndGet();
          System.err.println("Test operation failed for " + key + ": "
            + (result.failed() ? result.cause() : "value mismatch"));
        }
      });
  }
}
