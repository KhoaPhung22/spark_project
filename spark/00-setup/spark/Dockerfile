FROM docker.io/bitnami/spark:3.5
USER root
RUN apt update && apt install -y wget && apt install -y zip
RUN mkdir -p /data && chown -R 1001:root /data
RUN mkdir -p /opt/bitnami/spark/.ivy2 && chown -R 1001:root /opt/bitnami/spark/.ivy2
VOLUME /data
VOLUME /opt/bitnami/spark/.ivy2
RUN adduser --uid 1001 --quiet spark
#RUN usermod -d /home/spark spark
COPY ./install-miniconda.sh /tmp/install-miniconda.sh
RUN chmod +x /tmp/install-miniconda.sh && chown spark:spark /tmp/install-miniconda.sh
COPY ./environment.yml /tmp/environment.yml
RUN chown spark:spark /tmp/environment.yml
USER 1001
ENV HOME="/home/spark"
RUN bash /tmp/install-miniconda.sh && rm /tmp/install-miniconda.sh && rm /tmp/environment.yml
ENV PATH="/home/spark/miniconda3/bin:$PATH"
