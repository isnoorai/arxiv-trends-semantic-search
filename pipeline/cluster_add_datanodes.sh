#!/bin/bash
# Turns the single-node HDFS on this machine into a real multi-node cluster by
# starting extra DataNodes as separate processes, each with its own ports, its
# own storage directory and its own logs.
#
# The NameNode treats them exactly as it would DataNodes on other machines:
# blocks are replicated between them and `hdfs dfsadmin -report` lists them
# separately. Nothing in the existing setup is modified -- this only adds.
#
#   bash cluster_add_datanodes.sh start 2    # start 2 extra DataNodes
#   bash cluster_add_datanodes.sh stop
#   bash cluster_add_datanodes.sh report

set -e
ACTION="${1:-start}"
COUNT="${2:-2}"

export JAVA_HOME="/Library/Java/JavaVirtualMachines/temurin-17.jdk/Contents/Home"
export PATH="/opt/homebrew/bin:$PATH"

BASE_CONF="$(brew --prefix hadoop)/libexec/etc/hadoop"
CLUSTER_HOME="$HOME/hadoop-cluster"

if [ ! -d "$BASE_CONF" ]; then
  echo "cannot find the hadoop config at $BASE_CONF"; exit 1
fi

start_one () {
  local n="$1"
  local conf="$CLUSTER_HOME/dn$n/conf"
  local data="$CLUSTER_HOME/dn$n/data"
  local logs="$CLUSTER_HOME/dn$n/logs"
  local pids="$CLUSTER_HOME/dn$n/pids"
  mkdir -p "$conf" "$data" "$logs" "$pids"

  # Start from the machine's real config so the DataNode finds the NameNode,
  # then override only what has to be unique per node.
  cp "$BASE_CONF"/*.xml "$conf"/ 2>/dev/null || true

  # Ports: the stock DataNode uses 9866/9864/9867. Each extra node is offset
  # by 10 so nothing collides.
  local off=$(( n * 10 ))
  cat > "$conf/hdfs-site.xml" <<XML
<?xml version="1.0"?>
<?xml-stylesheet type="text/xsl" href="configuration.xsl"?>
<configuration>
  <property><name>dfs.datanode.data.dir</name><value>file://$data</value></property>
  <property><name>dfs.datanode.address</name><value>0.0.0.0:$((9866 + off))</value></property>
  <property><name>dfs.datanode.http.address</name><value>0.0.0.0:$((9864 + off))</value></property>
  <property><name>dfs.datanode.ipc.address</name><value>0.0.0.0:$((9867 + off))</value></property>
  <!-- Two DataNodes on one host share a hostname, so let the NameNode tell
       them apart by storage directory rather than by host. -->
  <property><name>dfs.datanode.hostname</name><value>localhost</value></property>
</configuration>
XML

  echo "starting extra DataNode $n  (ports $((9866 + off))/$((9864 + off))/$((9867 + off)))"
  HADOOP_CONF_DIR="$conf" \
  HADOOP_LOG_DIR="$logs" \
  HADOOP_PID_DIR="$pids" \
  HADOOP_IDENT_STRING="dn$n" \
    hdfs --daemon start datanode
}

case "$ACTION" in
  start)
    for i in $(seq 1 "$COUNT"); do start_one "$i"; done
    echo
    echo "waiting for the NameNode to register them..."
    sleep 12
    hdfs dfsadmin -report | grep -E "^(Live datanodes|Name:|Hostname:|DFS Used)" | head -20
    echo
    echo "Now raise replication so new files are stored on more than one node:"
    echo "  hdfs dfs -setrep -w 2 /arxiv/raw"
    ;;
  stop)
    for d in "$CLUSTER_HOME"/dn*/; do
      [ -d "$d" ] || continue
      n=$(basename "$d")
      echo "stopping $n"
      HADOOP_CONF_DIR="$d/conf" HADOOP_LOG_DIR="$d/logs" \
      HADOOP_PID_DIR="$d/pids" HADOOP_IDENT_STRING="$n" \
        hdfs --daemon stop datanode || true
    done
    ;;
  report)
    hdfs dfsadmin -report
    ;;
  *)
    echo "usage: $0 {start [n]|stop|report}"; exit 1 ;;
esac
