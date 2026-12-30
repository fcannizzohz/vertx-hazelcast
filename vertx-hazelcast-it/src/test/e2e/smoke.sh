#!/bin/sh
# Copyright (c) 2026 Contributors to the Eclipse Foundation
#
# This program and the accompanying materials are made available under the
# terms of the Eclipse Public License 2.0 which is available at
# http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
# which is available at https://www.apache.org/licenses/LICENSE-2.0.
#
# SPDX-License-Identifier: EPL-2.0 OR Apache-2.0

set -eu

# All comparisons return an empty vector until the condition is met.
query='(count(up{job="vertx"} == 1) == 3)
  and (count(up{job="hazelcast"} == 1) == 3)
  and (count(vertx_cluster_nodes == 3) == 3)
  and (count(hazelcast_members == 3) == 3)
  and (count(rate(vertx_test_success_total[20s]) > 0) == 3)
  and (count(increase(vertx_test_put_errors_total[20s]) == 0) == 3)
  and (count(increase(vertx_test_get_errors_total[20s]) == 0) == 3)
  and (sum(increase(vertx_test_failure_total[20s])) == 0)
  and (sum(rate(hazelcast_test_puts_total[20s])) > 0)
  and (sum(rate(hazelcast_test_gets_total[20s])) > 0)
  and (sum(hazelcast_test_backup_entries) > 0)'

for attempt in $(seq 1 30); do
  if curl -fsSG --max-time 5 --data-urlencode "query=$query" http://localhost:9090/api/v1/query |
      grep -Fq '"result":[{' &&
     curl -fsS --max-time 5 http://localhost:3000/api/dashboards/uid/vertx-hazelcast-e2e >/dev/null &&
     curl -fsS --max-time 5 http://localhost:8080/ >/dev/null; then
    echo "Three members and three clients are healthy. Reads, writes and backups are active."
    exit 0
  fi
  sleep 3
done

echo "Check http://localhost:9090/targets and docker compose logs" >&2
exit 1
