FROM apache/spark:3.5.7-java17-python3
USER root
RUN apt update && apt install -y wget && apt install -y zip && apt install python-is-python3 && apt install -y python3.10-venv
RUN apt-get autoremove -y && apt-get clean && rm -rf /var/lib/apt/lists/*
RUN mkdir -p /data && chown -R spark:root /data
RUN mkdir -p /nonexistent/.ivy2 && chown -R spark:root /nonexistent/.ivy2
VOLUME /data
VOLUME /nonexistent/.ivy2
RUN adduser --uid 185 --quiet spark
#RUN usermod -d /home/spark spark
COPY ./install-miniconda.sh /tmp/install-miniconda.sh
RUN chmod +x /tmp/install-miniconda.sh && chown spark:spark /tmp/install-miniconda.sh
COPY ./environment.yml /tmp/environment.yml
RUN chown spark:spark /tmp/environment.yml
USER spark
ENV HOME="/home/spark"
RUN bash /tmp/install-miniconda.sh && rm /tmp/install-miniconda.sh && rm /tmp/environment.yml
ENV PATH="/opt/spark/bin:/opt/spark/sbin:/home/spark/miniconda3/bin:$PATH"