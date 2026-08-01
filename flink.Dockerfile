FROM flink:1.19.0-scala_2.12-java17

USER root

RUN apt-get update && \
    apt-get install -y python-is-python3 python3-pip wget && \
    rm -rf /var/lib/apt/lists/*

RUN pip3 install apache-flink==1.19.0
RUN pip3 install psycopg2-binary
RUN pip install "elasticsearch>=8,<9"

RUN wget -P /opt/flink/lib https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.2.0-1.19/flink-sql-connector-kafka-3.2.0-1.19.jar && \ 
    wget -P /opt/flink/lib https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.6.1/kafka-clients-3.6.1.jar && \
    wget -P /opt/flink/lib  https://jdbc.postgresql.org/download/postgresql-42.7.3.jar && \
    wget -P /opt/flink/lib https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/3.1.2-1.18/flink-connector-jdbc-3.1.2-1.18.jar


USER flink