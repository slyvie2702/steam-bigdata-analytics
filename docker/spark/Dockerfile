# Ảnh Spark 3.5.3 chính thức (Java 17, Python 3) + numpy cho Spark MLlib (ALS, K-Means)
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu
USER root
RUN pip3 install --no-cache-dir "numpy<2" "pandas<2.3" "pyarrow<18" pymongo
ENV PYTHONPATH=/opt/project
