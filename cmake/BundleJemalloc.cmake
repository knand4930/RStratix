# Copies the jemalloc shared library rstratixd links against into the binary tarball
# (lib/libjemalloc.so.2, found through the binary's $ORIGIN/../lib search path), with
# jemalloc's license (BSD-2-Clause). No-op when rstratixd is built without jemalloc.
#   cmake -DLIB=<path to libjemalloc> -DDEST=<tarball root> -P BundleJemalloc.cmake
if(NOT LIB OR NOT EXISTS "${LIB}")
  return()
endif()
get_filename_component(real "${LIB}" REALPATH)
file(MAKE_DIRECTORY "${DEST}/lib" "${DEST}/share/doc/jemalloc")
file(COPY_FILE "${real}" "${DEST}/lib/libjemalloc.so.2")
foreach(lic /usr/share/doc/libjemalloc2/copyright /usr/share/licenses/jemalloc/COPYING /usr/share/doc/jemalloc/COPYING)
  if(EXISTS "${lic}")
    file(COPY_FILE "${lic}" "${DEST}/share/doc/jemalloc/COPYING")
    break()
  endif()
endforeach()
