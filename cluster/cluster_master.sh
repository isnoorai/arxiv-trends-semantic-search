#!/usr/bin/env bash
# Switch this machine's HDFS from localhost to the network, so a DataNode
# on a second laptop can join. Run on the NameNode machine (Nuraiym).
#
#   bash cluster_master.sh up          # go network mode and restart HDFS
#   bash cluster_master.sh spread      # make every block exist on both laptops
#   bash cluster_master.sh report      # who is in the cluster right now
#   bash cluster_master.sh down        # go back to localhost-only
#
# It never invents storage paths: the directories the NameNode and the local
# DataNode already use are read from the live configuration and kept as they
# are, so no existing data is lost or hidden.
set -euo pipefail

MY_IP="$(ipconfig getifaddr en0 || true)"
[ -z "$MY_IP" ] && MY_IP="$(ipconfig getifaddr en1 || true)"
if [ -z "$MY_IP" ]; then
  echo "could not find this machine's IP on en0/en1" >&2
  exit 1
fi

if [ -n "${HADOOP_CONF_DIR:-}" ] && [ -d "$HADOOP_CONF_DIR" ]; then
  CONF="$HADOOP_CONF_DIR"
else
  CONF="$(brew --prefix hadoop)/libexec/etc/hadoop"
fi
[ -d "$CONF" ] || { echo "hadoop conf dir not found: $CONF" >&2; exit 1; }

BACKUP="$HOME/Desktop/css439/cluster/conf_backup"

case "${1:-report}" in
  up)
    echo "=== reading the paths this cluster already uses ==="
    OLD_FS="$(hdfs getconf -confKey fs.defaultFS)"
    TMP_DIR="$(hdfs getconf -confKey hadoop.tmp.dir)"
    NN_DIR="$(hdfs getconf -confKey dfs.namenode.name.dir)"
    DN_DIR="$(hdfs getconf -confKey dfs.datanode.data.dir)"
    echo "  fs.defaultFS            $OLD_FS"
    echo "  hadoop.tmp.dir          $TMP_DIR"
    echo "  dfs.namenode.name.dir   $NN_DIR"
    echo "  dfs.datanode.data.dir   $DN_DIR"
    echo "  -> these are kept exactly as they are"

    # Refuse to run if the NameNode directory is not where it says it is.
    NN_PATH="${NN_DIR#file://}"; NN_PATH="${NN_PATH%%,*}"
    if [ ! -d "$NN_PATH/current" ]; then
      echo "the namenode directory $NN_PATH/current does not exist - stopping before anything is changed" >&2
      exit 1
    fi
    echo "  namenode metadata found in $NN_PATH/current"

    mkdir -p "$BACKUP"
    for f in core-site.xml hdfs-site.xml; do
      [ -f "$BACKUP/$f" ] || cp "$CONF/$f" "$BACKUP/$f"
    done
    echo "original conf saved in $BACKUP"

    # Stop the daemons directly. start-dfs.sh / stop-dfs.sh reach every node
    # over SSH using the address in fs.defaultFS; when the laptop has changed
    # network that address is dead, the SSH hangs, and the old NameNode is left
    # running and still holding the lock on the metadata directory - which then
    # kills the new one on startup.
    echo "=== stopping HDFS (no ssh) ==="
    for d in namenode datanode secondarynamenode; do
      hdfs --daemon stop "$d" 2>/dev/null || true
    done
    bash "$HOME/Desktop/css439/project/pipeline/cluster_add_datanodes.sh" stop 2>/dev/null || true
    sleep 3

    # Anything that survived a polite stop gets killed, or the metadata
    # directory stays locked.
    LEFT="$(jps | grep -E 'NameNode|DataNode|SecondaryNameNode' | awk '{print $1}' || true)"
    if [ -n "$LEFT" ]; then
      echo "killing leftover daemons: $LEFT"
      echo "$LEFT" | xargs kill -9 2>/dev/null || true
      sleep 3
    fi
    echo "still running: $(jps | grep -cE 'NameNode|DataNode' || true)"

    cat > "$CONF/core-site.xml" <<XML
<?xml version="1.0"?>
<?xml-stylesheet type="text/xsl" href="configuration.xsl"?>
<configuration>
  <property>
    <name>fs.defaultFS</name>
    <value>hdfs://$MY_IP:8020</value>
  </property>
  <property>
    <name>hadoop.tmp.dir</name>
    <value>$TMP_DIR</value>
  </property>
</configuration>
XML

    cat > "$CONF/hdfs-site.xml" <<XML
<?xml version="1.0"?>
<?xml-stylesheet type="text/xsl" href="configuration.xsl"?>
<configuration>
  <!-- the directories that already hold our data, unchanged -->
  <property><name>dfs.namenode.name.dir</name><value>$NN_DIR</value></property>
  <property><name>dfs.datanode.data.dir</name><value>$DN_DIR</value></property>

  <!-- listen on every interface, not only on loopback -->
  <property><name>dfs.namenode.rpc-bind-host</name><value>0.0.0.0</value></property>
  <property><name>dfs.namenode.servicerpc-bind-host</name><value>0.0.0.0</value></property>
  <property><name>dfs.namenode.http-bind-host</name><value>0.0.0.0</value></property>

  <!-- two laptops -> keep two copies of every block -->
  <property><name>dfs.replication</name><value>2</value></property>

  <!-- laptops on a hotspot have no DNS names, so register them by IP -->
  <property>
    <name>dfs.namenode.datanode.registration.ip-hostname-check</name>
    <value>false</value>
  </property>
</configuration>
XML
    echo "=== conf rewritten: namenode moves from localhost to $MY_IP ==="

    echo "=== starting HDFS (no ssh) ==="
    hdfs --daemon start namenode
    sleep 8
    if ! jps | grep -q NameNode; then
      echo "the namenode did not stay up - last 40 lines of its log:" >&2
      LOG="$(ls -t "$(dirname "$(readlink -f "$(command -v hdfs)")")"/../logs/*namenode*.log 2>/dev/null | head -1 || true)"
      [ -z "$LOG" ] && LOG="$(ls -t /opt/homebrew/Cellar/hadoop/*/libexec/logs/*namenode*.log 2>/dev/null | head -1 || true)"
      [ -n "$LOG" ] && tail -n 40 "$LOG" >&2
      exit 1
    fi
    hdfs --daemon start datanode
    sleep 6

    echo "=== is the data still there? ==="
    hdfs dfs -du -h /arxiv || true

    echo "=== datanodes right now ==="
    hdfs dfsadmin -report -live | grep -E "Live datanodes|^Name:|DFS Used%" || true

    echo
    echo "=== give Rauza this ==="
    echo "    MASTER_IP=$MY_IP"
    ;;

  spread)
    echo "=== asking HDFS to keep two copies of every block ==="
    echo "this is what physically moves data onto the second laptop"
    hdfs dfs -setrep -w 2 /arxiv/raw
    echo "=== where the blocks live now ==="
    hdfs fsck /arxiv/raw 2>/dev/null | grep -E "Total blocks|Average block replication|Under-replicated" || true
    ;;

  down)
    echo "=== back to localhost-only ==="
    for d in namenode datanode secondarynamenode; do
      hdfs --daemon stop "$d" 2>/dev/null || true
    done
    sleep 3
    jps | grep -E 'NameNode|DataNode' | awk '{print $1}' | xargs kill -9 2>/dev/null || true
    if [ -d "$BACKUP" ]; then
      cp "$BACKUP/core-site.xml" "$CONF/core-site.xml"
      cp "$BACKUP/hdfs-site.xml" "$CONF/hdfs-site.xml"
      echo "conf restored from $BACKUP"
    fi
    hdfs --daemon start namenode
    sleep 8
    hdfs --daemon start datanode
    sleep 5
    hdfs dfsadmin -report -live | grep -E "Live datanodes" || true
    ;;

  logs)
    LOG="$(ls -t /opt/homebrew/Cellar/hadoop/*/libexec/logs/*namenode*.log 2>/dev/null | head -1 || true)"
    if [ -z "$LOG" ]; then
      echo "could not find the namenode log; look for a 'logs' folder under $(brew --prefix hadoop)/libexec" >&2
      exit 1
    fi
    echo "=== $LOG ==="
    tail -n 60 "$LOG"
    ;;

  report|"")
    echo "=== my IP ==="
    echo "$MY_IP"
    echo "=== fs.defaultFS ==="
    hdfs getconf -confKey fs.defaultFS
    echo "=== datanodes in the cluster ==="
    hdfs dfsadmin -report -live | grep -E "Live datanodes|^Name:|^Hostname:|DFS Used%|Configured Capacity" || true
    echo "=== replication of our data ==="
    hdfs fsck /arxiv 2>/dev/null | grep -E "Total blocks|Average block replication|Under-replicated|Default replication" || true
    ;;

  *)
    echo "usage: bash cluster_master.sh [up|spread|report|logs|down]" >&2
    exit 1
    ;;
esac
