FROM flink:1.19-scala_2.12

USER root

RUN apt-get update && \
    apt-get install -y python3 python3-pip curl && \
    ln -sf /usr/bin/python3 /usr/bin/python

COPY requirements.txt /tmp/requirements.txt

RUN pip3 install --no-cache-dir --upgrade pip && \
    pip3 install --no-cache-dir -r /tmp/requirements.txt

WORKDIR /opt/flink/usrlib

COPY . /opt/flink/usrlib

USER flink