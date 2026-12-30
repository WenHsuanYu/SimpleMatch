#!/bin/sh
set -eu

fail() {
  printf 'Kafka KRaft bootstrap refused: %s\n' "$*" >&2
  exit 1
}

data_dir="${KAFKA_DATA_DIR:-/var/lib/kafka/data}"
config_dir="${KAFKA_CONFIG_DIR:-/etc/kafka/generated}"
storage_bin="${KAFKA_STORAGE_BIN:-/opt/kafka/bin/kafka-storage.sh}"
cluster_id="${KAFKA_CLUSTER_ID:?KAFKA_CLUSTER_ID is required}"
pod_name="${POD_NAME:?POD_NAME is required}"
node_id="${NODE_ID:?NODE_ID is required}"

case "$node_id" in
  0|1|2) ;;
  *) fail "node ID must be one of 0, 1, or 2, got $node_id" ;;
esac
case "$pod_name" in
  kafka-0|kafka-1|kafka-2) ;;
  *) fail "unexpected StatefulSet pod name: $pod_name" ;;
esac
[ "$pod_name" = "kafka-$node_id" ] ||
  fail "pod $pod_name does not match node ID $node_id"

mkdir -p "$data_dir" "$config_dir"
config_file="$config_dir/server.properties"
cat >"$config_file" <<EOF
process.roles=broker,controller
node.id=$node_id
controller.quorum.voters=0@kafka-0.kafka-headless:9093,1@kafka-1.kafka-headless:9093,2@kafka-2.kafka-headless:9093
listeners=INTERNAL://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
advertised.listeners=INTERNAL://$pod_name.kafka-headless:9092
listener.security.protocol.map=INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT
inter.broker.listener.name=INTERNAL
controller.listener.names=CONTROLLER
log.dirs=$data_dir
num.partitions=5
default.replication.factor=3
min.insync.replicas=2
offsets.topic.replication.factor=3
offsets.retention.minutes=129600
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
auto.create.topics.enable=false
unclean.leader.election.enable=false
log.retention.ms=2592000000
EOF

meta_file="$data_dir/meta.properties"
if [ -e "$meta_file" ]; then
  [ -f "$meta_file" ] || fail "$meta_file exists but is not a regular file"
  actual_cluster_id="$(awk -F= '$1 == "cluster.id" { print $2 }' "$meta_file" | tail -n 1)"
  actual_node_id="$(awk -F= '$1 == "node.id" { print $2 }' "$meta_file" | tail -n 1)"
  [ "$actual_cluster_id" = "$cluster_id" ] ||
    fail "existing cluster ID $actual_cluster_id does not match $cluster_id"
  [ "$actual_node_id" = "$node_id" ] ||
    fail "existing node ID $actual_node_id does not match $node_id"
  printf 'Kafka KRaft metadata verified for %s (cluster %s).\n' "$pod_name" "$cluster_id"
else
  unexpected_entry="$(find "$data_dir" -mindepth 1 -maxdepth 1 ! -name lost+found -print -quit)"
  [ -z "$unexpected_entry" ] ||
    fail "data exists without meta.properties: $unexpected_entry"
  "$storage_bin" format --config "$config_file" --cluster-id "$cluster_id"
  [ -f "$meta_file" ] || fail "storage format did not create $meta_file"
  actual_cluster_id="$(awk -F= '$1 == "cluster.id" { print $2 }' "$meta_file" | tail -n 1)"
  actual_node_id="$(awk -F= '$1 == "node.id" { print $2 }' "$meta_file" | tail -n 1)"
  [ "$actual_cluster_id" = "$cluster_id" ] ||
    fail "storage format produced cluster ID $actual_cluster_id, expected $cluster_id"
  [ "$actual_node_id" = "$node_id" ] ||
    fail "storage format produced node ID $actual_node_id, expected $node_id"
  printf 'Kafka KRaft storage formatted once for %s (cluster %s).\n' "$pod_name" "$cluster_id"
fi
