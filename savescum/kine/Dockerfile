FROM golang:1.24-alpine3.22 AS build

RUN apk add --no-cache gcc musl-dev

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY main.go ./
COPY pkg ./pkg

RUN CGO_ENABLED=1 CGO_CFLAGS="-DSQLITE_ENABLE_DBSTAT_VTAB=1 -DSQLITE_USE_ALLOCA=1" \
    go build -ldflags "-extldflags -static -s" -o /out/kine .

FROM alpine:3.22
RUN apk add --no-cache ca-certificates
COPY --from=build /out/kine /bin/kine
EXPOSE 2379/tcp 8080/tcp
ENTRYPOINT ["/bin/kine"]
