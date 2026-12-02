# Broker comparison benchmark (bench/compare/brokerbench.cpp): RStratix vs Kafka vs
# Redpanda vs NATS, each through its own client library. Opt-in because it downloads
# and builds the C client libraries librdkafka and nats.c from source:
#   cmake -S . -B build-compare -DCMAKE_BUILD_TYPE=Release -DRSTRATIX_BUILD_COMPARE=ON
#   cmake --build build-compare --target brokerbench
option(RSTRATIX_BUILD_COMPARE "Build bench/compare/brokerbench (fetches librdkafka and nats.c sources)" OFF)
if(RSTRATIX_BUILD_COMPARE)
  include(FetchContent)
  # librdkafka (Kafka/Redpanda protocol): static, no optional codecs or SASL needed here
  set(RDKAFKA_BUILD_STATIC ON CACHE BOOL "" FORCE)
  set(RDKAFKA_BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
  set(RDKAFKA_BUILD_TESTS OFF CACHE BOOL "" FORCE)
  set(WITH_SSL OFF CACHE BOOL "" FORCE)
  set(WITH_SASL OFF CACHE BOOL "" FORCE)
  set(WITH_ZSTD OFF CACHE BOOL "" FORCE)
  set(WITH_CURL OFF CACHE BOOL "" FORCE)
  set(ENABLE_LZ4_EXT OFF CACHE BOOL "" FORCE)
  FetchContent_Declare(librdkafka URL https://github.com/confluentinc/librdkafka/archive/refs/tags/v2.16.0.tar.gz)
  # nats.c (NATS core + JetStream)
  set(NATS_BUILD_WITH_TLS OFF CACHE BOOL "" FORCE)
  set(NATS_BUILD_STREAMING OFF CACHE BOOL "" FORCE)
  set(NATS_BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
  set(NATS_BUILD_LIB_SHARED OFF CACHE BOOL "" FORCE)
  set(NATS_BUILD_LIB_STATIC ON CACHE BOOL "" FORCE)
  FetchContent_Declare(cnats URL https://github.com/nats-io/nats.c/archive/refs/tags/v3.15.0.tar.gz)
  set(BUILD_TESTING_SAVED ${BUILD_TESTING})
  set(BUILD_TESTING OFF CACHE BOOL "" FORCE)
  FetchContent_MakeAvailable(librdkafka cnats)
  set(BUILD_TESTING ${BUILD_TESTING_SAVED} CACHE BOOL "" FORCE)
  add_executable(brokerbench bench/compare/brokerbench.cpp)
  target_link_libraries(brokerbench PRIVATE rstratix_client rdkafka nats_static rstratix_options)
  target_include_directories(brokerbench PRIVATE ${librdkafka_SOURCE_DIR}/src ${cnats_SOURCE_DIR}/src)
endif()
