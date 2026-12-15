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

import io.vertx.core.VertxException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * @author <a href="https://smartrics.it">Fabrizio Cannizzo</a>
 */
@Timeout(10)
public class ClusterEventTest {

  @Test
  void waitingForAClusterEventFailsInsteadOfHangingWhenTheEventCannotRun() {
    HazelcastClusterManager manager = new HazelcastClusterManager();
    AtomicBoolean ran = new AtomicBoolean();
    // executeClusterEvent drops actions on an inactive manager; a caller waiting for completion must not block forever.
    assertThrows(VertxException.class, () -> manager.runClusterEvent(() -> ran.set(true)));
    assertFalse(ran.get());
  }
}
