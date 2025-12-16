FROM openjdk:11-jre-slim

ENV SPARK_VERSION=3.3.2
ENV HADOOP_VERSION=3

RUN apt-get update && \
    apt-get install -y curl bash tar wget python3 python3-pip procps && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

# ✅ FIXED: download spark from Apache archive
RUN wget https://archive.apache.org/dist/spark/spark-$SPARK_VERSION/spark-$SPARK_VERSION-bin-hadoop$HADOOP_VERSION.tgz \
    && tar -xzf spark-$SPARK_VERSION-bin-hadoop$HADOOP_VERSION.tgz -C /opt \
    && mv /opt/spark-$SPARK_VERSION-bin-hadoop$HADOOP_VERSION /opt/spark \
    && rm spark-$SPARK_VERSION-bin-hadoop$HADOOP_VERSION.tgz

ENV SPARK_HOME=/opt/spark
ENV PATH="$PATH:$SPARK_HOME/bin:$SPARK_HOME/sbin"

CMD ["bash"]
