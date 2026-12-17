
FROM flink:1.19.1-scala_2.12-java17

USER root

# Install Python and required utilities
RUN apt-get update && \
    apt-get install -y python3 python3-pip wget && \
    pip3 install --no-cache-dir apache-flink==1.19.1 && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Install Flink Kafka connector
RUN wget -P /opt/flink/lib \
    https://repo1.maven.org/maven2/org/apache/flink/flink-connector-kafka/3.2.0-1.19/flink-connector-kafka-3.2.0-1.19.jar

# Install Kafka client dependency
RUN wget -P /opt/flink/lib \
    https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.0/kafka-clients-3.4.0.jar

# Copy Flink application
COPY rideflow_job.py /opt/flink/rideflow_job.py

WORKDIR /opt/flink

# Create Python command alias
RUN ln -s /usr/bin/python3 /usr/bin/python

USER flink
