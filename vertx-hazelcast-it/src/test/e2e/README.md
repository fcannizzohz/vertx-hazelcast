# Vert.x Hazelcast client-mode E2E test

Run from this directory with Docker Compose v2. The image build uses Maven to compile
`vertx-hazelcast` from this checkout and download the Vert.x dependencies. The same
runtime jars go on every member and client so the members can run the cluster
manager's configuration, lease and subscription tasks.

```sh
docker compose up --build -d --wait
sh smoke.sh
```

The smoke check needs curl. It waits for three healthy members and three active
clients, checks the two cluster views, map traffic, backups and recent failures
through Prometheus, and checks that Grafana and Management Center respond.

| Local service | What to check |
| --- | --- |
| [Grafana](http://localhost:3000/d/vertx-hazelcast-e2e) | Three nodes in each cluster view, verified reads, failures, per-member puts and gets, primary and backup entries |
| [Hazelcast Management Center](http://localhost:8080) | Cluster `vertx-e2e`, its three members, connected clients and the `test` map |
| [Prometheus](http://localhost:9090/targets) | Three `hazelcast` and three `vertx` targets, scraped every five seconds |

Each stateless `app` replica supplies a Hazelcast `ClientConfig` to
`HazelcastClusterManager`. The manager's client handles both Vert.x clustering
and access to the shared `test` IMap. Each replica writes a random key and value,
then asks a consumer on the clustered event bus to read the key. Any replica can
handle the request. The writer compares the reply with the original value.

### Workload settings

| Compose variable | Default | Meaning |
| --- | ---: | --- |
| `MAP_OPS_PER_SECOND` | 100 | Combined target across three replicas. Each check uses one put and one get, giving 50 of each per second at the default rate. |
| `MAP_TTL_SECONDS` | 10 | Lifetime in seconds applied to every new write to the `test` map. Existing entries keep their original TTL. |

Set positive integers in a local `.env` file or pass them when recreating the clients.
For example, to run at 60 operations per second with a five-second TTL:

```sh
MAP_OPS_PER_SECOND=60 MAP_TTL_SECONDS=5 docker compose up -d --no-deps --wait app
```

Each replica rounds its timer interval to the nearest millisecond (minimum 1 ms)
and limits itself to eight outstanding checks. Slow operations and outages can
reduce throughput.

Grafana shows separate rates for `vertx_test_put_errors_total` on the writer
and `vertx_test_get_errors_total` on the replica that executes the read.
`vertx_test_failure_total` counts failed checks on the writer, including map errors,
event bus failures and value mismatches. A failed map operation can increment
both its operation counter and the failed check counter.

To restart the clients while the members keep serving data, run
`docker compose restart app`. Use `docker compose logs -f app` to inspect the workload.
Prometheus uses Compose DNS to discover each replica after restarts.

Stop the workload with `docker compose stop app` and resume with
`docker compose start app`. Run `docker compose down` to remove the stack.
The map lives in member memory and is discarded when all members stop.
