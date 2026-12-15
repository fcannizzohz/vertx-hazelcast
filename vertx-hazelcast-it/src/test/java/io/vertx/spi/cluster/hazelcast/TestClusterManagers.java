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

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.config.Config;
import com.hazelcast.core.HazelcastInstance;

import java.util.function.Function;

/**
 * Test access to the package-private lifecycle modes, for suites outside this package that must control how the
 * Hazelcast instance is created.
 *
 * @author <a href="https://smartrics.it">Fabrizio Cannizzo</a>
 */
public final class TestClusterManagers {
  private TestClusterManagers() { }

  public static HazelcastClusterManager member(Config config, Function<Config, HazelcastInstance> instanceFactory) {
    return new HazelcastClusterManager(new MemberMode(config, instanceFactory));
  }

  public static HazelcastClusterManager client(ClientConfig config, Function<ClientConfig,
      HazelcastInstance> instanceFactory) {
    return new HazelcastClusterManager(new ClientMode(config, instanceFactory));
  }
}
