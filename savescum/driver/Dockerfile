FROM debian:bookworm-slim

ARG BUN_VERSION=1.4.5

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl unzip libstdc++6 \
    && curl -fsSL "https://github.com/oven-sh/bun/releases/download/bun-v${BUN_VERSION}/bun-linux-x64-baseline.zip" -o /tmp/bun.zip \
    && unzip -oq /tmp/bun.zip -d /tmp/bun \
    && install -m 0755 /tmp/bun/bun-linux-x64-baseline/bun /bin/bun \
    && rm -rf /tmp/bun /tmp/bun.zip /var/lib/apt/lists/*

WORKDIR /app
COPY package.json /app/package.json
RUN /bin/bun install --no-save

COPY jakubsokolowski-savescum-0.1.0.tgz /tmp/savescum-sdk.tgz
RUN mkdir -p /app/node_modules/@jakubsokolowski/savescum \
    && tar -xzf /tmp/savescum-sdk.tgz --strip-components=1 -C /app/node_modules/@jakubsokolowski/savescum \
    && rm -f /tmp/savescum-sdk.tgz

COPY oracle.ts /app/oracle.ts
COPY driver.ts /app/driver.ts

ENTRYPOINT ["/bin/bun", "run", "/app/driver.ts"]
