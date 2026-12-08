FROM apache/spark:4.3.0

COPY requirements.txt /opt/spark/work-dir/requirements.txt
USER root
ENV HOME="/opt/spark/work-dir"
ENV SPARK_MASTER_HOST="spark-master"
RUN mkdir /opt/spark/events \
&& chown -R spark:spark /opt/spark/events \
&& chown -R spark:spark /opt/spark/work-dir \
&& pip install -r /opt/spark/work-dir/requirements.txt 
USER spark
COPY ivy.xml /tmp/ivy.xml
RUN java -jar /opt/spark/jars/ivy-*.jar \
    -ivy /tmp/ivy.xml \
    -cache /tmp/ivy-cache \
    -retrieve "/opt/spark/jars/[artifact]-[revision](-[classifier]).[ext]"
WORKDIR /opt/spark/work-dir
COPY spark-defaults.conf "${SPARK_HOME}/conf/"
ENTRYPOINT ["/bin/bash"]
