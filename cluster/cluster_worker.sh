#!/usr/bin/env bash
# Join this laptop to Nuraiym's HDFS cluster as a second DataNode.
# Run on Rauza's machine.
#
#   MASTER_IP=172.20.10.8 bash cluster_worker.sh up
#   bash cluster_worker.sh report
#   bash cluster_worker.sh down
#
set -euo pipefail

# Hadoop on this machine is a plain unpacked release, not a brew install, so it
# is not on PATH by default.
for H in "$HOME/hadoop" "$HOME/hadoop-3.4.1" "/opt/homebrew/opt/hadoop/libexec"; do
  if [ -x "$H/bin/hdfs" ]; then
    export HADOOP_HOME="$H"
    export PATH="$H/bin:$H/sbin:$PATH"
    break
  fi
done

MY_IP="$(ipconfig getifaddr en0 || true)"
[ -z "$MY_IP" ] && MY_IP="$(ipconfig getifaddr en1 || true)"
if [ -z "$MY_IP" ]; then
  echo "could not find this machine's IP on en0/en1" >&2
  exit 1
fi

# Our own config lives here, separate from any Hadoop defaults on this machine
CONF="$HOME/css439-worker/conf"
DATA="$HOME/css439-worker/dn"
LOGS="$HOME/css439-worker/logs"
PIDS="$HOME/css439-worker/pids"
mkdir -p "$CONF" "$DATA" "$LOGS" "$PIDS"

export HADOOP_CONF_DIR="$CONF"
export HADOOP_LOG_DIR="$LOGS"
export HADOOP_PID_DIR="$PIDS"
export HADOOP_IDENT_STRING="worker"

# A config directory holding only core-site.xml and hdfs-site.xml is not enough:
# Hadoop also needs log4j.properties, hadoop-env.sh and the rest, and the daemon
# exits at startup without them. Start from a full copy of the installation's
# own config and overwrite only the two files we care about.
if [ -n "${HADOOP_HOME:-}" ] && [ -d "$HADOOP_HOME/etc/hadoop" ]; then
  cp -R "$HADOOP_HOME/etc/hadoop/." "$CONF/" 2>/dev/null || true
fi
if [ ! -f "$CONF/log4j.properties" ]; then
  echo "could not find a complete hadoop config to copy from (looked in ${HADOOP_HOME:-unset}/etc/hadoop)" >&2
  exit 1
fi

if [ -z "${JAVA_HOME:-}" ] || [ ! -x "${JAVA_HOME:-}/bin/java" ]; then
  if /usr/libexec/java_home >/dev/null 2>&1; then
    export JAVA_HOME="$(/usr/libexec/java_home)"
  else
    JBIN="$(command -v java || true)"
    [ -n "$JBIN" ] && export JAVA_HOME="$(dirname "$(dirname "$JBIN")")"
  fi
fi
if [ ! -x "${JAVA_HOME:-}/bin/java" ]; then
  echo "no usable JAVA_HOME found - set it by hand and run again" >&2
  exit 1
fi
# hadoop-env.sh in the copied config may point at a JDK that is not here
echo "export JAVA_HOME=\"$JAVA_HOME\"" >> "$CONF/hadoop-env.sh"

case "${1:-report}" in
  up)
    : "${MASTER_IP:?set MASTER_IP first, e.g. MASTER_IP=172.20.10.8 bash cluster_worker.sh up}"

    echo "=== this machine: $MY_IP   namenode: $MASTER_IP:8020 ==="

    cat > "$CONF/core-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property>
    <name>fs.defaultFS</name>
    <value>hdfs://$MASTER_IP:8020</value>
  </property>
</configuration>
XML

    cat > "$CONF/hdfs-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>dfs.datanode.data.dir</name><value>file://$DATA</value></property>
  <property><name>dfs.datanode.hostname</name><value>$MY_IP</value></property>
  <property><name>dfs.datanode.address</name><value>0.0.0.0:9866</value></property>
  <property><name>dfs.datanode.http.address</name><value>0.0.0.0:9864</value></property>
  <property><name>dfs.datanode.ipc.address</name><value>0.0.0.0:9867</value></property>
  <property><name>dfs.replication</name><value>2</value></property>
  <property>
    <name>dfs.namenode.datanode.registration.ip-hostname-check</name>
    <value>false</value>
  </property>
</configuration>
XML

    echo "=== can this machine reach the namenode? ==="
    if nc -z -G 3 "$MASTER_IP" 8020; then
      echo "port 8020 is open"
    else
      echo "CANNOT reach $MASTER_IP:8020 - check the wifi and the firewall on the other laptop" >&2
      exit 1
    fi

    echo "=== starting the datanode ==="
    echo "  JAVA_HOME       $JAVA_HOME"
    echo "  HADOOP_HOME     ${HADOOP_HOME:-unset}"
    echo "  HADOOP_CONF_DIR $CONF"
    hdfs --daemon stop datanode 2>/dev/null || true
    sleep 2
    jps | grep DataNode | awk '{print $1}' | xargs kill -9 2>/dev/null || true
    hdfs --daemon start datanode || true
    sleep 8

    echo "=== did it start? ==="
    if jps | grep -q DataNode; then
      jps | grep DataNode
    else
      echo "the datanode did not stay up - last 40 lines of its log:" >&2
      LOG="$(ls -t "$LOGS"/*datanode*.log 2>/dev/null | head -1 || true)"
      if [ -n "$LOG" ]; then
        echo "--- $LOG ---" >&2
        tail -n 40 "$LOG" >&2
      else
        echo "no log file in $LOGS" >&2
        ls -la "$LOGS" >&2 || true
      fi
      exit 1
    fi

    echo "=== does it see the cluster? ==="
    hdfs dfs -ls / || true
    echo
    echo "now run 'bash cluster_master.sh report' on the other laptop - it should say Live datanodes (2)"
    ;;

  down)
    hdfs --daemon stop datanode 2>/dev/null || true
    echo "datanode stopped"
    ;;

  report)
    echo "=== my IP ==="; echo "$MY_IP"
    echo "=== java ==="; "$JAVA_HOME/bin/java" -version 2>&1 | head -1
    echo "=== hadoop ==="; which hdfs || echo "hadoop is NOT installed"
    echo "=== running java daemons ==="; jps || true
    echo "=== how much disk is free ==="; df -h "$HOME" | tail -1
    ;;

  *)
    echo "usage: [MASTER_IP=x.x.x.x] bash cluster_worker.sh [up|down|report]" >&2
    exit 1
    ;;
esac
