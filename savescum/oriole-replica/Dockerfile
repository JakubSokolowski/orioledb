FROM orioledb/orioledb:pg17-nightly-20261215-7836c82

COPY start-replica.sh /usr/local/bin/start-replica.sh
RUN chmod +x /usr/local/bin/start-replica.sh

STOPSIGNAL SIGINT
ENTRYPOINT ["/usr/local/bin/start-replica.sh"]
