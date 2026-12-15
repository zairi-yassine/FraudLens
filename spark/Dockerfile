FROM docker.io/bitnamilegacy/spark:3.5.6

USER root
# Créer un utilisateur avec l'UID utilisé par Bitnami (1001)
RUN echo "spark:x:1001:1001:Spark User:/opt/bitnami/spark:/bin/bash" >> /etc/passwd
# On définit les versions
ENV DELTA_VERSION=3.1.0
ENV HADOOP_VERSION=3.3.4
ENV AWS_SDK_VERSION=1.12.262

# Ajoute cette ligne pour forcer Spark à utiliser les JARs locaux
ENV SPARK_EXTRA_CLASSPATH=/opt/bitnami/spark/jars/*

ENV HADOOP_USER_NAME=spark

# Téléchargement des JARs (Delta et AWS S3A)
RUN curl -o /opt/bitnami/spark/jars/delta-spark_2.12-${DELTA_VERSION}.jar https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/${DELTA_VERSION}/delta-spark_2.12-${DELTA_VERSION}.jar && \
    curl -o /opt/bitnami/spark/jars/delta-storage-${DELTA_VERSION}.jar https://repo1.maven.org/maven2/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar && \
    curl -o /opt/bitnami/spark/jars/hadoop-aws-${HADOOP_VERSION}.jar https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar && \
    curl -o /opt/bitnami/spark/jars/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_VERSION}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar && \
    curl -o /opt/bitnami/spark/jars/spark-sql-kafka-0-10_2.12-3.5.6.jar https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.6/spark-sql-kafka-0-10_2.12-3.5.6.jar && \
    curl -o /opt/bitnami/spark/jars/kafka-clients-3.4.1.jar https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar && \
    curl -o /opt/bitnami/spark/jars/spark-token-provider-kafka-0-10_2.12-3.5.6.jar https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.6/spark-token-provider-kafka-0-10_2.12-3.5.6.jar && \
    curl -o /opt/bitnami/spark/jars/commons-pool2-2.11.1.jar https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar 

RUN pip install numpy pandas mlflow


USER 1001