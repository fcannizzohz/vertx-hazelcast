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

import com.hazelcast.core.HazelcastInstance;

interface HazelcastMode {

  HazelcastInstance start(HazelcastClusterManager manager);

  String nodeId();

  void stop();

  String clusterHost();

  String clusterPublicHost();
}
