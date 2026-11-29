# For Spark 3.5 with Python3, Java 11, and Scala 2.12 on Ubuntu
# (note this is not the latest spark image)
FROM apache/spark:python3

USER root

# Install numpy
RUN pip3 install numpy

USER spark
WORKDIR /opt/spark