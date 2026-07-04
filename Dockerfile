FROM openjdk:8-jre-slim

RUN apt-get update && apt-get install -y curl netcat && rm -rf /var/lib/apt/lists/*

ENV HADOOP_VERSION=3.3.4
ENV HIVE_METASTORE_VERSION=3.0.0
ENV HADOOP_HOME=/opt/hadoop
ENV HIVE_HOME=/opt/hive-metastore

RUN curl -L https://archive.apache.org/dist/hive/hive-standalone-metastore-${HIVE_METASTORE_VERSION}/hive-standalone-metastore-${HIVE_METASTORE_VERSION}-bin.tar.gz | tar -xz -C /opt && \
    mv /opt/hive-standalone-metastore-${HIVE_METASTORE_VERSION}-bin ${HIVE_HOME}

RUN curl -L https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz | tar -xz -C /opt && \
    mv /opt/hadoop-${HADOOP_VERSION} ${HADOOP_HOME}

RUN curl -L https://jdbc.postgresql.org/download/postgresql-42.6.0.jar -o ${HIVE_HOME}/lib/postgresql-42.6.0.jar

RUN cp ${HADOOP_HOME}/share/hadoop/tools/lib/hadoop-aws-${HADOOP_VERSION}.jar ${HIVE_HOME}/lib/ && \
    cp ${HADOOP_HOME}/share/hadoop/tools/lib/aws-java-sdk-bundle-*.jar ${HIVE_HOME}/lib/

EXPOSE 9083

CMD if ! /opt/hive-metastore/bin/schematool -dbType postgres -info; then /opt/hive-metastore/bin/schematool -dbType postgres -initSchema; fi && /opt/hive-metastore/bin/start-metastore
