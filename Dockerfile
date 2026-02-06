FROM apache/spark:4.1.1
USER root
RUN pip install polars xxhash pyspark pyarrow pandas
USER spark
