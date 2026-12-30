cmake_minimum_required(VERSION 3.24)
project(rstratix VERSION 0.18.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE RelWithDebInfo CACHE STRING "" FORCE)
endif()

option(RSTRATIX_FETCH_BOOST "Download Boost when no system Boost is found" ON)
option(RSTRATIX_BUILD_TESTS "Build tests" ON)
option(RSTRATIX_SANITIZE "Build with ASan+UBSan" OFF)
option(RSTRATIX_TSAN "Build with ThreadSanitizer (data races, lock order)" OFF)
option(RSTRATIX_STATIC_LIBSTDCXX "Link libstdc++/libgcc statically (portable packages for older distributions)" OFF)

# ---------------------------------------------------------------- Boost
# record project-relative source paths in every target, fetched Boost included
# (reproducible builds; no build-machine paths in shipped binaries)
add_compile_options("-ffile-prefix-map=${CMAKE_SOURCE_DIR}/=" "-ffile-prefix-map=${CMAKE_BINARY_DIR}/=")
find_package(Boost 1.83 CONFIG QUIET COMPONENTS json)
if(Boost_FOUND)
  message(STATUS "rstratix: using system Boost ${Boost_VERSION}")
  add_library(rstratix_boost INTERFACE)
  target_link_libraries(rstratix_boost INTERFACE Boost::headers Boost::json)
elseif(RSTRATIX_FETCH_BOOST)
  message(STATUS "rstratix: system Boost not found, fetching Boost 1.89")
  include(FetchContent)
  set(BOOST_INCLUDE_LIBRARIES asio beast json)
  set(BOOST_ENABLE_CMAKE ON)
  FetchContent_Declare(Boost
    URL https://github.com/boostorg/boost/releases/download/boost-1.89.0/boost-1.89.0-cmake.tar.xz
    DOWNLOAD_EXTRACT_TIMESTAMP ON
    EXCLUDE_FROM_ALL)
  FetchContent_MakeAvailable(Boost)
  add_library(rstratix_boost INTERFACE)
  target_link_libraries(rstratix_boost INTERFACE Boost::asio Boost::beast Boost::json)
else()
  message(FATAL_ERROR "Boost >= 1.83 not found (install libboost-all-dev or enable RSTRATIX_FETCH_BOOST)")
endif()

find_package(OpenSSL REQUIRED)
find_package(Threads REQUIRED)

# ---------------------------------------------------------------- warnings
add_library(rstratix_options INTERFACE)
target_compile_options(rstratix_options INTERFACE -Wall -Wextra -Wpedantic -Wno-unused-parameter -Wno-missing-field-initializers)
target_compile_definitions(rstratix_options INTERFACE BOOST_ASIO_NO_DEPRECATED RSTRATIX_VERSION="${PROJECT_VERSION}")
if(RSTRATIX_STATIC_LIBSTDCXX)
  target_link_options(rstratix_options INTERFACE -static-libstdc++ -static-libgcc)
endif()
if(RSTRATIX_SANITIZE)
  target_compile_options(rstratix_options INTERFACE -fsanitize=address,undefined -fno-omit-frame-pointer)
  target_link_options(rstratix_options INTERFACE -fsanitize=address,undefined)
endif()

if(RSTRATIX_TSAN)
  target_compile_options(rstratix_options INTERFACE -fsanitize=thread -fno-omit-frame-pointer)
  target_link_options(rstratix_options INTERFACE -fsanitize=thread)
endif()

# ---------------------------------------------------------------- hardware kernels (assembly)
# Hand-written kernels are used only where a benchmark shows a gain over the C++ version
# (see docs/ENGINEERING.md). Portable C++ fallbacks are always compiled.
set(RSTRATIX_ASM_SOURCES "")
if(CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|AMD64|amd64)$")
  enable_language(ASM)
  set(RSTRATIX_ASM_SOURCES src/common/crc32c_x86_64.S)
endif()

# ---------------------------------------------------------------- compute engine (Fortran, optional)
# cmake/RStratixCompute.cmake sets RSTRATIX_COMPUTE_SOURCES, RSTRATIX_COMPUTE_LIBS and
# RSTRATIX_COMPUTE_DEFS (RSTRATIX_HAVE_FORTRAN when a Fortran compiler is available).
include(cmake/RStratixCompute.cmake)

# ---------------------------------------------------------------- core library
add_library(rstratix_core
  ${RSTRATIX_ASM_SOURCES}
  ${RSTRATIX_COMPUTE_SOURCES}
  src/common/exec.cpp
  src/common/io_governor.cpp
  src/common/decompress.cpp
  src/common/durable_file.cpp
  src/storage/sync.cpp
  src/raft/raft.cpp
  src/raft/storage.cpp
  src/common/crc32c.cpp
  src/common/log.cpp
  src/common/metrics.cpp
  src/common/config.cpp
  src/common/message.cpp
  src/common/config_validate.cpp
  src/storage/object_store.cpp
  src/common/lz4.cpp
  src/storage/keyring.cpp
  src/storage/coded_file.cpp
  src/storage/survey.cpp
  src/storage/segment.cpp
  src/storage/log.cpp
  src/storage/capture.cpp
  src/storage/meta_store.cpp
  src/storage/partition_store.cpp
  src/broker/strategies.cpp
  src/broker/dedup.cpp
  src/broker/schema.cpp
  src/broker/tenants.cpp
  src/broker/subject.cpp
  src/broker/subscription_index.cpp
  src/broker/stream.cpp
  src/broker/queue.cpp
  src/broker/exchange.cpp
  src/broker/consumer_group.cpp
  src/broker/pipeline.cpp
  src/broker/broker.cpp
  src/broker/connections.cpp
  src/broker/admin.cpp
  src/cache/algo.cpp
  src/cache/cache.cpp
  src/cache/pubsub.cpp
  src/cache/resp.cpp
  src/cache/snapshot.cpp
  src/cache/types.cpp
  src/auth/auth.cpp
  src/auth/token_store.cpp
  src/auth/scram.cpp
  src/auth/oidc.cpp
  src/net/codec.cpp
  src/net/http_client.cpp
  src/ops/sysinfo.cpp
  src/ops/service.cpp
  src/ops/backup.cpp
  src/ops/new_cluster.cpp
)
target_include_directories(rstratix_core PUBLIC include)
target_link_libraries(rstratix_core PUBLIC rstratix_boost Threads::Threads OpenSSL::SSL OpenSSL::Crypto ${RSTRATIX_COMPUTE_LIBS} PRIVATE rstratix_options)
target_compile_definitions(rstratix_core PUBLIC ${RSTRATIX_COMPUTE_DEFS})
target_compile_definitions(rstratix_core PUBLIC RSTRATIX_VERSION="${PROJECT_VERSION}")

add_library(rstratix_server_lib
  src/net/tcp_server.cpp
  src/net/udp_server.cpp
  src/kafka/record_batch.cpp
  src/kafka/groups.cpp
  src/kafka/transactions.cpp
  src/kafka/cluster_transactions.cpp
  src/kafka/gateway.cpp
  src/node/runtime.cpp
  src/ops/trace.cpp
  src/node/sampler.cpp
  src/node/cluster.cpp
  src/node/alerts.cpp
  src/node/diagnostics.cpp
  src/node/resources.cpp
  src/node/control_plane.cpp
  src/http/http_server.cpp
  src/http/dashboard.cpp
  src/raft/transport.cpp
  src/raft/group.cpp
  src/node/replication.cpp
  src/node/online_backup.cpp
  src/node/transactions.cpp
  src/node/federation.cpp
  src/node/mirror.cpp
)
target_link_libraries(rstratix_server_lib PUBLIC rstratix_core rstratix_client OpenSSL::SSL OpenSSL::Crypto PRIVATE rstratix_options)

add_library(rstratix_client src/client/client.cpp src/client/cluster_client.cpp src/client/udp_publisher.cpp src/net/quic.cpp)
target_link_libraries(rstratix_client PUBLIC rstratix_core OpenSSL::SSL OpenSSL::Crypto PRIVATE rstratix_options)

add_executable(rstratixd src/server/main.cpp)
target_link_libraries(rstratixd PRIVATE rstratix_server_lib rstratix_options)
# jemalloc for the daemon when available (system package libjemalloc2): about 10% less
# broker CPU per message and +7-12% throughput in the broker benchmarks, from fewer
# allocator stalls on the per-message paths. OFF or not found = glibc malloc.
set(RSTRATIX_JEMALLOC "AUTO" CACHE STRING "Link rstratixd with jemalloc: AUTO | ON | OFF")
if(NOT RSTRATIX_JEMALLOC STREQUAL "OFF" AND NOT RSTRATIX_SANITIZE AND NOT RSTRATIX_TSAN)
  find_library(RSTRATIX_JEMALLOC_LIB NAMES jemalloc libjemalloc.so.2)
  if(RSTRATIX_JEMALLOC_LIB)
    target_link_libraries(rstratixd PRIVATE ${RSTRATIX_JEMALLOC_LIB})
    # The binary tarball ships libjemalloc.so.2 in lib/ next to bin/. Installed (packaged)
    # binaries drop this build-tree search path and use the system library (Depends).
    set_target_properties(rstratixd PROPERTIES BUILD_RPATH "\$ORIGIN/../lib")
    message(STATUS "rstratix: rstratixd uses jemalloc (${RSTRATIX_JEMALLOC_LIB})")
  elseif(RSTRATIX_JEMALLOC STREQUAL "ON")
    message(FATAL_ERROR "RSTRATIX_JEMALLOC=ON but jemalloc was not found (install libjemalloc2 / libjemalloc-dev)")
  endif()
endif()

add_executable(rsxctl src/cli/rsxctl.cpp)
target_link_libraries(rsxctl PRIVATE rstratix_client rstratix_options)

# connectors: a program of its own, next to the brokers
add_library(rstratix_connect_lib src/connect/runner.cpp src/connect/builtin.cpp src/connect/processor.cpp src/connect/stateful.cpp)
target_link_libraries(rstratix_connect_lib PUBLIC rstratix_client PRIVATE rstratix_options)
add_executable(rstratix-connect src/cli/connect.cpp)
target_link_libraries(rstratix-connect PRIVATE rstratix_connect_lib rstratix_options)

add_executable(rstratix src/cli/rstratix.cpp)
target_link_libraries(rstratix PRIVATE rstratix_client rstratix_options)

add_executable(rstratix-crashtest tools/crashtest.cpp)  # persistence reliability under SIGKILL / disk full
target_link_libraries(rstratix-crashtest PRIVATE rstratix_client rstratix_options)
add_executable(rstratix-powertest tools/powertest.cpp)  # what is left after a power cut (bench/reliability/run_power_cut.sh)
target_link_libraries(rstratix-powertest PRIVATE rstratix_client rstratix_options)
add_executable(rstratix-scaletest tools/scaletest.cpp)  # queue depth 10M-100M, 100-1,000 connections
target_link_libraries(rstratix-scaletest PRIVATE rstratix_client rstratix_options)
add_executable(rstratix-benchreport tools/benchreport.cpp)  # scaling matrix -> CSV/JSON/Markdown/SVG
target_link_libraries(rstratix-benchreport PRIVATE rstratix_core rstratix_options)
add_executable(rstratix-repltest tools/repltest.cpp)  # 3-node replication: failover, rejoin, quorum loss
target_link_libraries(rstratix-repltest PRIVATE rstratix_client rstratix_options)
add_executable(rstratix-loadtest tools/loadtest.cpp)  # many queues, mixed/churn/worker-crash workloads, disk full, I/O faults, cold restart
target_link_libraries(rstratix-loadtest PRIVATE rstratix_client rstratix_options)
enable_language(C)
add_library(rstratix_faultfs SHARED tools/faultfs.c)  # LD_PRELOAD storage fault injection for rstratix-loadtest io-faults
target_link_libraries(rstratix_faultfs PRIVATE dl)
add_executable(rstratix-cachebench tools/cachebench.cpp)  # load generator for the RStratix cache (Redis protocol)
target_link_libraries(rstratix-cachebench PRIVATE rstratix_options Threads::Threads)
add_executable(rstratix-chaostest tools/chaostest.cpp tools/mixedload.cpp)  # 3/5-node partitions, ack-time leader kill, cluster soak
target_link_libraries(rstratix-chaostest PRIVATE rstratix_server_lib rstratix_client rstratix_options)
include(cmake/RStratixCompare.cmake)
add_executable(rstratix-bench bench/bench.cpp bench/bench_crc.cpp bench/bench_compute.cpp)
target_link_libraries(rstratix-bench PRIVATE rstratix_server_lib rstratix_client rstratix_options)



# ---------------------------------------------------------------- tests
if(RSTRATIX_BUILD_TESTS)
  enable_testing()
  add_executable(rstratix_tests
    tests/main.cpp
    tests/test_common.cpp
    tests/test_cache.cpp
    tests/test_cache_resp.cpp
    tests/test_cache_snapshot.cpp
    tests/test_storage.cpp
    tests/test_subject.cpp
    tests/test_queue.cpp
    tests/test_replicated_queue.cpp
    tests/test_shared_definitions.cpp
    tests/test_http_replicated.cpp
    tests/test_stream.cpp
    tests/test_exchange.cpp
    tests/test_consumer_group.cpp
    tests/test_broker.cpp
    tests/test_auth.cpp
    tests/test_integration.cpp
    tests/test_fault.cpp
    tests/test_tls.cpp
    tests/test_tokens.cpp
    tests/test_oidc.cpp
    tests/test_logging.cpp
    tests/test_services.cpp
    tests/test_control_plane.cpp
    tests/test_cluster.cpp
    tests/test_auth_policies.cpp
    tests/test_install.cpp
    tests/test_crc.cpp
    tests/test_compute.cpp
    tests/test_exec.cpp
    tests/test_resources.cpp
    tests/test_raft.cpp
    tests/test_raft_group.cpp
    tests/test_federation.cpp
    tests/test_mirror.cpp
    tests/test_schema.cpp
    tests/test_tenants.cpp
    tests/test_replicated_stream.cpp
    tests/test_partition_leaders.cpp
    tests/test_cluster_txn.cpp
    tests/test_transports.cpp
    tests/test_exactly_once.cpp
    tests/test_kafka.cpp
    tests/test_trace.cpp
    tests/test_backup.cpp
    tests/test_online_backup.cpp
    tests/test_write_once.cpp
    tests/test_encryption.cpp
    tests/test_compression.cpp
    tests/test_placement.cpp
    tests/test_membership.cpp
    tests/test_connect.cpp tests/test_object_store.cpp
  )
  target_include_directories(rstratix_tests PRIVATE tests)
  target_link_libraries(rstratix_tests PRIVATE rstratix_server_lib rstratix_connect_lib rstratix_client rstratix_options)
  target_compile_definitions(rstratix_tests PRIVATE RSTRATIX_CLI_PATH="$<TARGET_FILE:rstratix>")
  add_dependencies(rstratix_tests rstratix rstratixd)
  # Independent parts, so that `ctest -j4` runs them side by side.
  foreach(shard RANGE 0 3)
    add_test(NAME rstratix_tests_${shard} COMMAND rstratix_tests --shard=${shard}/4)
  endforeach()
  # What stores something again with encryption at rest.
  foreach(suite storage/ stream/ queue/ broker/ "write once" backup tier replicated cache-snapshot)
    add_test(NAME "rstratix_tests_encrypted_${suite}" COMMAND rstratix_tests ${suite})
    set_tests_properties("rstratix_tests_encrypted_${suite}" PROPERTIES ENVIRONMENT RSTRATIX_TEST_ENCRYPT=1)
  endforeach()
  foreach(suite kafka backup "write once" replicated mirror)
    add_test(NAME "rstratix_tests_compressed_${suite}" COMMAND rstratix_tests ${suite})
    set_tests_properties("rstratix_tests_compressed_${suite}" PROPERTIES ENVIRONMENT RSTRATIX_TEST_COMPRESS=1)
  endforeach()
  # The cache suites again with each fixed threading mode (the runs above use auto).
  foreach(mode single multi)
    add_test(NAME rstratix_tests_cache_${mode} COMMAND rstratix_tests cache)
    set_tests_properties(rstratix_tests_cache_${mode} PROPERTIES ENVIRONMENT RSTRATIX_TEST_CACHE=${mode})
  endforeach()
endif()

set_target_properties(rstratixd PROPERTIES ENABLE_EXPORTS ON)  # plugins resolve registry symbols
target_link_libraries(rstratixd PRIVATE ${CMAKE_DL_LIBS})

option(RSTRATIX_BUILD_EXAMPLES "Build example plugin" ON)
if(RSTRATIX_BUILD_EXAMPLES)
  add_library(rstratix_example_plugin MODULE examples/plugins/uppercase_processor.cpp)
  target_include_directories(rstratix_example_plugin PRIVATE include)
  target_link_libraries(rstratix_example_plugin PRIVATE rstratix_boost)
  set_target_properties(rstratix_example_plugin PROPERTIES PREFIX "lib")
endif()

# ---------------------------------------------------------------- installation & packaging
# Native packages are the primary distribution format:
#   cmake -B build-pkg -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX=/usr -DRSTRATIX_BUILD_TESTS=OFF
#   cmake --build build-pkg && (cd build-pkg && cpack)
# produces rstratix_<ver>_<arch>.deb plus optional component packages, an .rpm set when
# rpmbuild is available, and a binary .tar.gz.
include(GNUInstallDirs)
set(RSTRATIX_SYSCONFDIR "/etc/rstratix" CACHE PATH "configuration directory")
set(RSTRATIX_UNITDIR "${CMAKE_INSTALL_PREFIX}/lib/systemd/system" CACHE PATH "systemd unit directory")

add_executable(rstratix-export-dashboard tools/export_dashboard.cpp)
target_link_libraries(rstratix-export-dashboard PRIVATE rstratix_server_lib rstratix_options)
add_custom_command(OUTPUT ${CMAKE_BINARY_DIR}/share/dashboard/index.html
  COMMAND ${CMAKE_COMMAND} -E make_directory ${CMAKE_BINARY_DIR}/share/dashboard
  COMMAND rstratix-export-dashboard ${CMAKE_BINARY_DIR}/share/dashboard/index.html
  DEPENDS rstratix-export-dashboard)
add_custom_target(rstratix_dashboard_asset ALL DEPENDS ${CMAKE_BINARY_DIR}/share/dashboard/index.html)

# core: one process, minimal profile, systemd units, CLI
install(TARGETS rstratixd rstratix rsxctl rstratix-connect RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR} COMPONENT core)
install(FILES packaging/systemd/rstratix.service packaging/systemd/rstratix@.service DESTINATION ${RSTRATIX_UNITDIR} COMPONENT core)
install(FILES packaging/config/rstratix.conf DESTINATION ${RSTRATIX_SYSCONFDIR} COMPONENT core)
install(FILES README.md LICENSE NOTICE DESTINATION ${CMAKE_INSTALL_DOCDIR} COMPONENT core)
install(DIRECTORY docs/ DESTINATION ${CMAKE_INSTALL_DOCDIR} COMPONENT core FILES_MATCHING PATTERN "*.md")
# optional components (each only adds a conf.d drop-in and its assets)
# the web dashboard (≈36 KB page) ships in the core package; it binds to loopback like every other listener
install(FILES ${CMAKE_BINARY_DIR}/share/dashboard/index.html DESTINATION ${CMAKE_INSTALL_DATADIR}/rstratix/dashboard COMPONENT core)
install(FILES packaging/config/conf.d/50-dashboard.conf DESTINATION ${RSTRATIX_SYSCONFDIR}/conf.d COMPONENT core)
install(FILES packaging/config/conf.d/50-monitoring.conf DESTINATION ${RSTRATIX_SYSCONFDIR}/conf.d COMPONENT monitoring)
install(FILES deploy/grafana/rstratix-dashboard.json deploy/prometheus/prometheus.yml DESTINATION ${CMAKE_INSTALL_DATADIR}/rstratix/monitoring COMPONENT monitoring)
install(FILES packaging/config/conf.d/50-logging.conf DESTINATION ${RSTRATIX_SYSCONFDIR}/conf.d COMPONENT logging)
install(TARGETS rstratix-bench rstratix-cachebench rstratix-crashtest rstratix-scaletest rstratix-repltest rstratix-chaostest RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR} COMPONENT cluster-tools)
install(FILES packaging/config/cluster.conf.example DESTINATION ${CMAKE_INSTALL_DATADIR}/rstratix/cluster COMPONENT cluster-tools)
install(DIRECTORY deploy/docker/ DESTINATION ${CMAKE_INSTALL_DATADIR}/rstratix/docker COMPONENT docker)
install(DIRECTORY deploy/k8s/ DESTINATION ${CMAKE_INSTALL_DATADIR}/rstratix/kubernetes/manifests COMPONENT kubernetes)
install(DIRECTORY deploy/helm/ DESTINATION ${CMAKE_INSTALL_DATADIR}/rstratix/kubernetes/helm COMPONENT kubernetes)

set(CPACK_PACKAGE_NAME rstratix)
set(CPACK_PACKAGE_VENDOR "RStratix")
set(CPACK_PACKAGE_CONTACT "Nand Kishore <knand4930@gmail.com>")
set(CPACK_PACKAGE_DESCRIPTION_SUMMARY "RStratix messaging, event streaming and task distribution")
set(CPACK_PACKAGE_VERSION ${PROJECT_VERSION})
set(CPACK_COMPONENTS_ALL core monitoring logging cluster-tools docker kubernetes)
set(CPACK_GENERATOR "DEB")
set(CPACK_STRIP_FILES ON)
find_program(RPMBUILD rpmbuild)
if(RPMBUILD)
  list(APPEND CPACK_GENERATOR RPM)
endif()
# deb
set(CPACK_DEB_COMPONENT_INSTALL ON)
set(CPACK_DEBIAN_FILE_NAME DEB-DEFAULT)
set(CPACK_DEBIAN_PACKAGE_SECTION net)
set(CPACK_DEBIAN_CORE_PACKAGE_NAME rstratix)
set(CPACK_DEBIAN_CORE_PACKAGE_SHLIBDEPS ON)
set(CPACK_DEBIAN_CORE_PACKAGE_DEPENDS "adduser")  # used by postinst; minimal systems lack it
set(CPACK_DEBIAN_CORE_DESCRIPTION "RStratix node, CLI, web dashboard and systemd units (lightweight minimal profile)")
# rstratix-dashboard (0.2.0 pre-release split) is merged into the core package
set(CPACK_DEBIAN_CORE_PACKAGE_REPLACES "rstratix-dashboard")
set(CPACK_DEBIAN_CORE_PACKAGE_BREAKS "rstratix-dashboard")
set(CPACK_DEBIAN_CORE_PACKAGE_PROVIDES "rstratix-dashboard")
set(CPACK_RPM_CORE_PACKAGE_OBSOLETES "rstratix-dashboard")
set(CPACK_RPM_CORE_PACKAGE_PROVIDES "rstratix-dashboard")
file(WRITE ${CMAKE_BINARY_DIR}/deb/core/conffiles "${RSTRATIX_SYSCONFDIR}/rstratix.conf\n${RSTRATIX_SYSCONFDIR}/conf.d/50-dashboard.conf\n")
configure_file(packaging/deb/postinst ${CMAKE_BINARY_DIR}/deb/core/postinst COPYONLY)
configure_file(packaging/deb/prerm ${CMAKE_BINARY_DIR}/deb/core/prerm COPYONLY)
configure_file(packaging/deb/postrm ${CMAKE_BINARY_DIR}/deb/core/postrm COPYONLY)
set(CPACK_DEBIAN_CORE_PACKAGE_CONTROL_EXTRA "${CMAKE_BINARY_DIR}/deb/core/conffiles;${CMAKE_BINARY_DIR}/deb/core/postinst;${CMAKE_BINARY_DIR}/deb/core/prerm;${CMAKE_BINARY_DIR}/deb/core/postrm")
foreach(comp monitoring logging cluster-tools docker kubernetes)
  string(TOUPPER ${comp} COMP)  # CPack reads CPACK_DEBIAN_<COMPONENT>_* with the hyphen kept (CLUSTER-TOOLS)
  set(CPACK_DEBIAN_${COMP}_PACKAGE_NAME rstratix-${comp})
  set(CPACK_DEBIAN_${COMP}_PACKAGE_DEPENDS "rstratix (= ${PROJECT_VERSION})")
  set(CPACK_RPM_${COMP}_PACKAGE_NAME rstratix-${comp})
  set(CPACK_RPM_${COMP}_PACKAGE_REQUIRES "rstratix = ${PROJECT_VERSION}")
  if(NOT comp STREQUAL "cluster-tools")  # cluster-tools holds binaries: the build architecture (amd64)
    set(CPACK_DEBIAN_${COMP}_PACKAGE_ARCHITECTURE all)
    set(CPACK_RPM_${COMP}_PACKAGE_ARCHITECTURE noarch)
  endif()
  if(comp STREQUAL "monitoring" OR comp STREQUAL "logging")
    file(WRITE ${CMAKE_BINARY_DIR}/deb/${comp}/conffiles "${RSTRATIX_SYSCONFDIR}/conf.d/50-${comp}.conf\n")
    configure_file(packaging/deb/component-postinst ${CMAKE_BINARY_DIR}/deb/${comp}/postinst COPYONLY)
    set(CPACK_DEBIAN_${COMP}_PACKAGE_CONTROL_EXTRA "${CMAKE_BINARY_DIR}/deb/${comp}/conffiles;${CMAKE_BINARY_DIR}/deb/${comp}/postinst")
  endif()
endforeach()
set(CPACK_DEBIAN_CLUSTER-TOOLS_PACKAGE_SHLIBDEPS ON)
# rpm
set(CPACK_RPM_COMPONENT_INSTALL ON)
set(CPACK_RPM_FILE_NAME RPM-DEFAULT)
set(CPACK_RPM_CORE_PACKAGE_NAME rstratix)
set(CPACK_RPM_PACKAGE_LICENSE "Apache-2.0")
set(CPACK_RPM_CORE_POST_INSTALL_SCRIPT_FILE ${CMAKE_SOURCE_DIR}/packaging/rpm/post.sh)
set(CPACK_RPM_CORE_PRE_UNINSTALL_SCRIPT_FILE ${CMAKE_SOURCE_DIR}/packaging/rpm/preun.sh)
set(CPACK_RPM_CORE_POST_UNINSTALL_SCRIPT_FILE ${CMAKE_SOURCE_DIR}/packaging/rpm/postun.sh)
set(CPACK_RPM_USER_FILELIST "%config(noreplace) ${RSTRATIX_SYSCONFDIR}/rstratix.conf" "%config(noreplace) ${RSTRATIX_SYSCONFDIR}/conf.d/50-dashboard.conf"
    "%config(noreplace) ${RSTRATIX_SYSCONFDIR}/conf.d/50-monitoring.conf" "%config(noreplace) ${RSTRATIX_SYSCONFDIR}/conf.d/50-logging.conf")
set(CPACK_RPM_EXCLUDE_FROM_AUTO_FILELIST_ADDITION /etc /usr/lib/systemd /usr/lib/systemd/system /usr/share/doc)
include(CPack)

# Standalone binary tarball (generic Linux): `cmake --build build-pkg --target binary-tarball`
file(GLOB RSTRATIX_TARBALL_DOCS ${CMAKE_SOURCE_DIR}/README.md ${CMAKE_SOURCE_DIR}/LICENSE* ${CMAKE_SOURCE_DIR}/NOTICE* ${CMAKE_SOURCE_DIR}/CHANGELOG*)
add_custom_target(binary-tarball
  COMMAND ${CMAKE_COMMAND} -E rm -rf ${CMAKE_BINARY_DIR}/tarball
  COMMAND ${CMAKE_COMMAND} -E make_directory ${CMAKE_BINARY_DIR}/tarball/rstratix-${PROJECT_VERSION}/bin
  COMMAND ${CMAKE_COMMAND} -E copy $<TARGET_FILE:rstratixd> $<TARGET_FILE:rstratix> $<TARGET_FILE:rsxctl> $<TARGET_FILE:rstratix-connect> ${CMAKE_BINARY_DIR}/tarball/rstratix-${PROJECT_VERSION}/bin/
  COMMAND strip ${CMAKE_BINARY_DIR}/tarball/rstratix-${PROJECT_VERSION}/bin/rstratixd ${CMAKE_BINARY_DIR}/tarball/rstratix-${PROJECT_VERSION}/bin/rstratix ${CMAKE_BINARY_DIR}/tarball/rstratix-${PROJECT_VERSION}/bin/rsxctl ${CMAKE_BINARY_DIR}/tarball/rstratix-${PROJECT_VERSION}/bin/rstratix-connect
  COMMAND ${CMAKE_COMMAND} -E copy_directory ${CMAKE_SOURCE_DIR}/packaging ${CMAKE_BINARY_DIR}/tarball/rstratix-${PROJECT_VERSION}/packaging
  COMMAND ${CMAKE_COMMAND} -E copy ${CMAKE_BINARY_DIR}/share/dashboard/index.html ${CMAKE_BINARY_DIR}/tarball/rstratix-${PROJECT_VERSION}/share/rstratix/dashboard/index.html
  COMMAND ${CMAKE_COMMAND} -E copy_directory ${CMAKE_SOURCE_DIR}/docs ${CMAKE_BINARY_DIR}/tarball/rstratix-${PROJECT_VERSION}/docs
  COMMAND find ${CMAKE_BINARY_DIR}/tarball/rstratix-${PROJECT_VERSION}/docs -name "*.jsonl" -delete  # local output, not in git
  COMMAND ${CMAKE_COMMAND} -E copy ${RSTRATIX_TARBALL_DOCS} ${CMAKE_BINARY_DIR}/tarball/rstratix-${PROJECT_VERSION}/
  COMMAND ${CMAKE_COMMAND} -DLIB=${RSTRATIX_JEMALLOC_LIB} -DDEST=${CMAKE_BINARY_DIR}/tarball/rstratix-${PROJECT_VERSION}
          -P ${CMAKE_SOURCE_DIR}/cmake/BundleJemalloc.cmake
  COMMAND ${CMAKE_COMMAND} -E chdir ${CMAKE_BINARY_DIR}/tarball tar -czf ${CMAKE_BINARY_DIR}/rstratix-${PROJECT_VERSION}-linux-${CMAKE_SYSTEM_PROCESSOR}.tar.gz rstratix-${PROJECT_VERSION}
  DEPENDS rstratixd rstratix rsxctl rstratix-connect rstratix_dashboard_asset
  COMMENT "binary tarball: install with ./rstratix-${PROJECT_VERSION}/bin/rstratix install")
