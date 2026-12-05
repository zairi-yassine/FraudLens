FROM docker.io/bitnamilegacy/spark:3.5.6

USER root
# Créer un utilisateur avec l'UID utilisé par Bitnami (1001)
RUN echo "spark:x:1001:1001:Spark User:/opt/bitnami/spark:/bin/bash" >> /etc/passwd
# On définit les versions
ENV DELTA_VERSION=3.1.0
ENV HADOOP_VERSION=3.3.4
ENV AWS_SDK_VERSION=1.12.262

ENV HADOOP_USER_NAME=spark

# Téléchargement des JARs (Delta et AWS S3A)
RUN curl -o /opt/bitnami/spark/jars/delta-spark_2.12-${DELTA_VERSION}.jar https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/${DELTA_VERSION}/delta-spark_2.12-${DELTA_VERSION}.jar && \
    curl -o /opt/bitnami/spark/jars/delta-storage-${DELTA_VERSION}.jar https://repo1.maven.org/maven2/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar && \
    curl -o /opt/bitnami/spark/jars/hadoop-aws-${HADOOP_VERSION}.jar https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar && \
    curl -o /opt/bitnami/spark/jars/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_VERSION}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar\
    curl -o /opt/bitnami/spark/jars/spark-sql-kafka-0-10_2.12-3.5.6.jar https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.6/spark-sql-kafka-0-10_2.12-3.5.6.jar && 

USER 1001