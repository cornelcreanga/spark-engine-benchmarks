ARG SPARK_IMAGE=apache/spark:4.1.4
FROM ${SPARK_IMAGE}
USER root
COPY engine-jars/ /opt/spark/jars/
COPY iceberg-spark-runtime.jar /opt/spark/jars/iceberg-spark-runtime.jar
COPY spark-bench-jobs.jar /opt/spark/bench/spark-bench-jobs.jar
COPY config /opt/spark/bench/config
COPY run-select.py /opt/spark/bench/run-select.py
COPY sql /opt/spark/bench/sql
# The shared hostPath is initialized by the infrastructure helper, not chmodded here.
USER 185
