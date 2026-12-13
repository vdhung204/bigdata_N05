FROM python:3.11-slim-bullseye AS python

FROM apache/hive:4.0.1

USER root
COPY --from=python /usr/local/bin/python3 /usr/local/bin/python3.11 /usr/local/bin/
COPY --from=python /usr/local/lib/libpython3.11.so.1.0 /usr/local/lib/
COPY --from=python /usr/local/lib/python3.11 /usr/local/lib/python3.11
RUN ldconfig && python3 -c 'import csv, json, uuid'
