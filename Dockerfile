# libsignal: rebuilt only when LIBSIGNAL_VERSION changes, because nothing of this
# repository enters the stage.
FROM rust:1.98.1-alpine3.24 AS libsignal-ffi
ARG LIBSIGNAL_VERSION=v0.109.3
RUN apk add --no-cache git make cmake protoc protobuf-dev musl-dev g++ clang-dev
RUN git clone --depth 1 --branch "$LIBSIGNAL_VERSION" https://github.com/signalapp/libsignal /libsignal
WORKDIR /libsignal
RUN RUSTFLAGS="-Ctarget-feature=-crt-static" cargo build -p libsignal-ffi --profile=release \
    && mv target/release/libsignal_ffi.a /libsignal_ffi.a \
    && rm -rf target

FROM golang:1.27.5-alpine3.24 AS build
RUN apk add --no-cache git build-base zlib-dev
WORKDIR /src
COPY go.mod go.sum ./
COPY third_party/mautrix-signal/go.mod third_party/mautrix-signal/
RUN go mod download
COPY --from=libsignal-ffi /libsignal_ffi.a /usr/local/lib/libsignal_ffi.a
COPY . .
ENV LIBRARY_PATH=/usr/local/lib
RUN go build -trimpath -o /out/signal-bridge . \
    && go build -trimpath -o /out/signal-bridge-migrate ./cmd/migrate

FROM alpine:3.24
RUN apk add --no-cache ca-certificates libgcc libstdc++ zlib \
    && adduser -D -H -u 10001 bridge
COPY --from=build /out/ /usr/local/bin/
USER 10001
EXPOSE 8096
CMD ["signal-bridge"]
