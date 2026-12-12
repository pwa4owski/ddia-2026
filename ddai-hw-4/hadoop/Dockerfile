FROM ghcr.io/apache/hadoop:3.5.0@sha256:389d4c48dcfdc34815d5ad1c4d2aa6ca85714c9c40e34d01ba5acb55b62f2d72

USER root
RUN install -d -o hadoop -g users /var/lib/ddia-hdfs /opt/hw4
COPY --chown=hadoop:users conf/ /opt/hw4/conf/
COPY --chown=hadoop:users src/ /opt/hw4/src/
COPY --chown=hadoop:users test/ /opt/hw4/test/
COPY --chown=hadoop:users entrypoint.sh experiments.sh init.sh /opt/hw4/
USER hadoop

RUN mkdir /opt/hw4/classes /opt/hw4/test-classes \
    && javac --release 17 -cp "$(mapred classpath --glob)" -d /opt/hw4/classes /opt/hw4/src/*.java \
    && jar --create --file /opt/hw4/events.jar -C /opt/hw4/classes . \
    && javac --release 17 -cp /opt/hw4/events.jar -d /opt/hw4/test-classes /opt/hw4/test/EventsCheck.java

ENV HADOOP_CONF_DIR=/tmp/ddia-hadoop-conf \
    HADOOP_HEAPSIZE_MAX=384
ENTRYPOINT ["/usr/local/bin/dumb-init", "--", "bash", "/opt/hw4/entrypoint.sh"]
CMD ["bash"]
