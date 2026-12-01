# syntax=docker/dockerfile:1.7
# ---- build stage ------------------------------------------------------------------
FROM ubuntu:24.04 AS build
ARG DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
      g++-14 cmake ninja-build libboost-all-dev libssl-dev ca-certificates openssl \
    && rm -rf /var/lib/apt/lists/*
ENV CXX=g++-14
WORKDIR /src
COPY CMakeLists.txt ./
COPY include include
COPY src src
COPY bench bench
COPY tests tests
COPY examples examples
RUN cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DRSTRATIX_FETCH_BOOST=OFF \
 && cmake --build build -j"$(nproc)" \
 && ./build/rstratix_tests \
 && cmake --install build --prefix /opt/rstratix --strip

# ---- runtime stage ----------------------------------------------------------------
FROM ubuntu:24.04
ARG DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
      libssl3t64 libboost-json1.83.0 curl ca-certificates tini \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --home /data rstratix \
    && mkdir -p /data /etc/rstratix /plugins && chown rstratix /data
COPY --from=build /opt/rstratix/bin/ /usr/local/bin/
COPY config/rstratix.conf /etc/rstratix/rstratix.conf
USER rstratix
VOLUME ["/data"]
EXPOSE 4222 8222
ENV RSTRATIX_DATA_DIR=/data
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s \
  CMD curl -fsS http://127.0.0.1:8222/healthz || exit 1
ENTRYPOINT ["/usr/bin/tini", "--", "rstratixd"]
CMD ["--config=/etc/rstratix/rstratix.conf"]
