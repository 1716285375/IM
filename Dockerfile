# Single-stage image — building and running both happen on ubuntu:24.04.
#
# A multi-stage build would shave ~300 MB off the final image, but it
# requires hand-pinning the runtime .so packages (libprotobufNNt64,
# libmysqlclientNN, libhiredisX.Y, librdkafka++1, librdkafka1) and those
# names churn between Ubuntu releases.  For a demo-grade deployment the
# simplicity of a single stage beats the size win.  Tighten to
# multi-stage when production sizing actually matters.
FROM ubuntu:24.04

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential \
        cmake \
        ninja-build \
        pkg-config \
        protobuf-compiler \
        libprotobuf-dev \
        libmysqlclient-dev \
        libhiredis-dev \
        librdkafka-dev \
        coreutils \
        ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src

COPY . .

# The .pb.{h,cc} files tracked in the repo were generated from a user-local
# protoc 34.x build.  Inside the image we regenerate them against the
# apt-installed protoc (Ubuntu 24.04 ships 3.21.x) so the generated code
# links cleanly against the matching libprotobuf. This costs <100 ms and
# keeps the Dockerfile independent of the host toolchain version.
RUN rm -f src/proto/im_message.pb.h src/proto/im_message.pb.cc \
 && protoc -I proto --cpp_out=src/proto proto/im_message.proto

RUN cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
 && cmake --build build -j"$(nproc)" --target im-server im-consumer \
 && install -D build/im-server   /usr/local/bin/im-server \
 && install -D build/im-consumer /usr/local/bin/im-consumer \
 && rm -rf /src

WORKDIR /opt/im-server

# 18080: chat TCP, 19090: Prometheus scrape endpoint.
EXPOSE 18080 19090

# stdbuf -oL forces line-buffering on stdout so `docker compose logs -f`
# shows output in real time; the embedded Logger already flushes its file
# sink per line but does not flush std::cout explicitly.
ENTRYPOINT ["stdbuf", "-oL"]
CMD ["/usr/local/bin/im-server", "/etc/im-server/config.json"]
