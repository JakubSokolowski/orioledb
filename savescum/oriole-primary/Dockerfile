FROM orioledb/orioledb:pg17-nightly-20261215-7836c82

COPY 01-replication.sh /docker-entrypoint-initdb.d/01-replication.sh
COPY start-primary.sh /usr/local/bin/start-primary.sh
RUN chmod +x /docker-entrypoint-initdb.d/01-replication.sh /usr/local/bin/start-primary.sh

STOPSIGNAL SIGINT
ENTRYPOINT ["/usr/local/bin/start-primary.sh"]
