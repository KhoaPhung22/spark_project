FROM apache/spark:3.5.7-java17-python3
USER root
RUN apt update && apt install python-is-python3 && apt install -y python3.10-venv
RUN apt-get autoremove -y && apt-get clean && rm -rf /var/lib/apt/lists/*
RUN mkdir -p /data && chown -R spark:root /data
RUN mkdir -p /nonexistent/.ivy2 && chown -R spark:root /nonexistent/.ivy2
USER spark
ENV PATH="/opt/spark/bin:/opt/spark/sbin:$PATH"
VOLUME /data
VOLUME /nonexistent/.ivy2