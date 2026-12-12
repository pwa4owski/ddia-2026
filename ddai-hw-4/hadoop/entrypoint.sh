#!/usr/bin/env bash
set -euo pipefail

if [[ ! ${HDFS_BLOCK_MIB:-} =~ ^(1[6-9]|2[0-9]|3[0-2])$ ]]; then
    echo 'Set HDFS_BLOCK_MIB to the chosen integer from 16 to 32 in .env.' >&2
    exit 2
fi

export HDFS_BLOCK_BYTES=$((HDFS_BLOCK_MIB * 1024 * 1024))
mkdir -p "$HADOOP_CONF_DIR"
cp -a /opt/hadoop/etc/hadoop/. "$HADOOP_CONF_DIR/"
cp /opt/hw4/conf/*.xml "$HADOOP_CONF_DIR/"
sed -i "s/__BLOCK_BYTES__/$HDFS_BLOCK_BYTES/" "$HADOOP_CONF_DIR/hdfs-site.xml"

if [[ $1 == namenode ]]; then
    storage=/var/lib/ddia-hdfs/name
    mkdir -p "$storage"
    if [[ ! -f $storage/current/VERSION ]]; then
        if [[ -n $(ls -A "$storage") ]]; then
            echo "NameNode storage is nonempty and has no current/VERSION: $storage" >&2
            exit 1
        fi
        hdfs namenode -format -nonInteractive
    fi
    exec hdfs namenode
fi

exec "$@"
