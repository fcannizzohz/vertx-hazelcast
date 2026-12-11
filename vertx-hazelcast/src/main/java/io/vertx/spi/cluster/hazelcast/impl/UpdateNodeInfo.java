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

package io.vertx.spi.cluster.hazelcast.impl;

import com.hazelcast.map.EntryProcessor;
import com.hazelcast.map.ExtendedMapEntry;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.DataSerializable;

import java.io.IOException;
import java.util.Map;

/**
 * Runs on the partition owner: updates an existing node registration without resetting its lease. {@code IMap.put}
 * and {@code IMap.replace} would reset the entry's TTL to the map default.
 */
public final class UpdateNodeInfo implements EntryProcessor<String, HazelcastNodeInfo, Boolean>, DataSerializable {
  private HazelcastNodeInfo value;

  public UpdateNodeInfo() { }

  public UpdateNodeInfo(HazelcastNodeInfo value) { this.value = value; }

  @Override
  public Boolean process(Map.Entry<String, HazelcastNodeInfo> entry) {
    if (entry.getValue() == null) return false;
    ((ExtendedMapEntry<String, HazelcastNodeInfo>) entry).setValueWithoutChangingExpiryTime(value);
    return true;
  }

  @Override
  public void writeData(ObjectDataOutput out) throws IOException { out.writeObject(value); }

  @Override
  public void readData(ObjectDataInput in) throws IOException { value = in.readObject(); }
}

