FROM docker.io/apache/kafka@sha256:8f325fc00143fed78eabe00b033a86747078bb06edc21345d06651f77ae44f30
USER root
COPY apk/ /tmp/locked/
RUN apk add --no-network /tmp/locked/*.apk && rm -r /tmp/locked
USER appuser
