FROM ubuntu:24.04
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends systemd-sysv
COPY configure.sh probe.sh /opt/tmp-readiness/
ARG CASE=cleanup
ARG DELAY=12
RUN /bin/sh /opt/tmp-readiness/configure.sh "$CASE" "$DELAY"
HEALTHCHECK NONE
CMD []
