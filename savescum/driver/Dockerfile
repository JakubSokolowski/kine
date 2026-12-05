FROM node:22-slim

WORKDIR /app
RUN printf '{"name":"kine-savescum-driver","private":true,"type":"module"}\n' > /app/package.json \
    && npm install --no-audit --no-fund @grpc/grpc-js@1.13.4 @grpc/proto-loader@0.7.15

COPY etcd.proto /app/etcd.proto
COPY savescum.ts /app/savescum.ts
COPY driver.ts /app/driver.ts

ENTRYPOINT ["node", "--experimental-strip-types", "/app/driver.ts"]
