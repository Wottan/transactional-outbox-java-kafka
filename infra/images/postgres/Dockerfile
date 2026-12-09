FROM docker.io/library/golang@sha256:6fe2543c0b54c17b8b2f76b53fa15c6b4136bcf5bbb2f3f142546d688ca39ae8 AS builder
WORKDIR /src
COPY gosu.tar.gz /tmp/gosu.tar.gz
RUN tar -xzf /tmp/gosu.tar.gz --strip-components=1
COPY go.mod go.sum ./
COPY proxy/ /proxy/
RUN CGO_ENABLED=0 GOPROXY=file:///proxy GOSUMDB=off GOTOOLCHAIN=local go build -mod=readonly -trimpath -buildvcs=false -o /out/gosu .
FROM docker.io/library/postgres@sha256:9d9e487c1bd6413c52ccb3c02f46c8e37fa1e1d1a32a84519eb4e68d0ad1da30
USER root
COPY apk/ /tmp/locked/
RUN apk add --no-network /tmp/locked/*.apk && rm -r /tmp/locked
COPY apk-packages.lock /tmp/apk-packages.lock
RUN apk info -v | sort > /tmp/installed && cmp /tmp/apk-packages.lock /tmp/installed
COPY --from=builder /out/gosu /usr/local/bin/gosu
