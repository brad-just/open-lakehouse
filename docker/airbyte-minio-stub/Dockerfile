# No-op stand-in for the MinIO image that the Airbyte chart (1.9.x) unconditionally deploys when storage.type=minio.
# Official MinIO images are no longer published; on the in-cluster backend Airbyte is pointed at SeaweedFS instead
# (global.storage.minio.endpoint), so this pod and the bucket-creating pod only need to start and exit cleanly.
FROM busybox:1.37
RUN mkdir -p /usr/local/bin && printf '#!/bin/sh\nexec sleep 2147483647\n' > /usr/local/bin/stub-server \
 && printf '#!/bin/sh\nexit 0\n' > /bin/mc \
 && chmod +x /usr/local/bin/stub-server /bin/mc
USER 1000:1000
ENTRYPOINT ["/usr/local/bin/stub-server"]
