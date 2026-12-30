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

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

public class Member {
  public static void main(String[] args) throws IOException {
    Config config = new Config().setClusterName("vertx-e2e");
    var join = config.getNetworkConfig().getJoin();
    join.getAutoDetectionConfig().setEnabled(false);
    join.getMulticastConfig().setEnabled(false);
    join.getTcpIpConfig().setEnabled(true).setMembers(java.util.List.of(args));

    var member = Hazelcast.newHazelcastInstance(config);
    var map = member.getMap("test");
    var server = HttpServer.create(new InetSocketAddress(Integer.getInteger("metrics.port", 8080)), 0);
    server.createContext("/metrics", exchange -> {
      var stats = map.getLocalMapStats();
      String metrics = "hazelcast_members " + member.getCluster().getMembers().size() + "\n"
        + "hazelcast_test_owned_entries " + stats.getOwnedEntryCount() + "\n"
        + "hazelcast_test_backup_entries " + stats.getBackupEntryCount() + "\n"
        + "hazelcast_test_puts_total " + stats.getPutOperationCount() + "\n"
        + "hazelcast_test_gets_total " + stats.getGetOperationCount() + "\n";
      byte[] bytes = metrics.getBytes(StandardCharsets.UTF_8);
      exchange.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4");
      exchange.sendResponseHeaders(200, bytes.length);
      try (var body = exchange.getResponseBody()) {
        body.write(bytes);
      }
    });
    server.start();
    member.getLifecycleService().addLifecycleListener(event -> {
      if (event.getState() == com.hazelcast.core.LifecycleEvent.LifecycleState.SHUTDOWN) {
        server.stop(0);
      }
    });
  }
}
