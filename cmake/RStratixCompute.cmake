# Compute engine: C++ reference kernels (always) + optional Fortran kernels.
#
# Outputs (consumed by the top-level CMakeLists.txt for rstratix_core):
#   RSTRATIX_COMPUTE_SOURCES  C++ kernels, engine facade and the `aggregate` processor
#   RSTRATIX_COMPUTE_LIBS     rstratix_compute_fortran when the Fortran kernels are built
#   RSTRATIX_COMPUTE_DEFS     RSTRATIX_HAVE_FORTRAN=1 when the Fortran kernels are built
#
# RSTRATIX_FORTRAN = AUTO (default: use a Fortran compiler if one works), ON (require
# one) or OFF (C++ kernels only). The project builds and works fully without Fortran.
#
# Compiler flags (both engines get the same optimisation level and ISA so the benchmark
# compares like with like):
#   -O3, baseline ISA of the toolchain (no -march=native: packages must be portable;
#   -march=x86-64-v2/v3 would help both engines equally and is a packaging decision).
#   No -ffast-math / -fno-protect-parens / -Ofast: the kernels rely on IEEE NaN tests
#   (NaN samples are skipped) and on a fixed summation order so that both engines agree
#   to ~1e-12; value-changing optimisations would break both.
set(RSTRATIX_FORTRAN "AUTO" CACHE STRING "Build the optional Fortran compute kernels (AUTO|ON|OFF)")
set_property(CACHE RSTRATIX_FORTRAN PROPERTY STRINGS AUTO ON OFF)
string(TOUPPER "${RSTRATIX_FORTRAN}" _rsx_fortran_mode)
if(NOT _rsx_fortran_mode MATCHES "^(AUTO|ON|OFF)$")
  message(FATAL_ERROR "RSTRATIX_FORTRAN must be AUTO, ON or OFF (got '${RSTRATIX_FORTRAN}')")
endif()

set(RSTRATIX_COMPUTE_SOURCES
  src/compute/kernels_cpp.cpp
  src/compute/engine.cpp
  src/compute/aggregate.cpp)
set(RSTRATIX_COMPUTE_LIBS "")
set(RSTRATIX_COMPUTE_DEFS "")
set_source_files_properties(src/compute/kernels_cpp.cpp PROPERTIES COMPILE_OPTIONS "-O3")

set(_rsx_have_fortran OFF)
if(NOT _rsx_fortran_mode STREQUAL "OFF")
  include(CheckLanguage)
  check_language(Fortran)
  if(CMAKE_Fortran_COMPILER)
    enable_language(Fortran)
    set(_rsx_have_fortran ON)
  elseif(_rsx_fortran_mode STREQUAL "ON")
    message(FATAL_ERROR "RSTRATIX_FORTRAN=ON but no working Fortran compiler was found "
                        "(set CMAKE_Fortran_COMPILER or use RSTRATIX_FORTRAN=AUTO|OFF)")
  endif()
endif()

if(_rsx_have_fortran)
  add_library(rstratix_compute_fortran STATIC src/compute/kernels.f90)
  set_target_properties(rstratix_compute_fortran PROPERTIES
    POSITION_INDEPENDENT_CODE ON
    Fortran_MODULE_DIRECTORY ${CMAKE_BINARY_DIR}/fortran-modules)
  if(CMAKE_Fortran_COMPILER_ID STREQUAL "GNU")
    # -gno-record-gcc-switches: keep the build machine's toolchain path (-fintrinsic-modules-path)
    # out of the DWARF producer string (reproducible builds, like -ffile-prefix-map)
    target_compile_options(rstratix_compute_fortran PRIVATE -O3 -std=f2018 -fimplicit-none -Wall -Wextra -gno-record-gcc-switches)
  else()
    target_compile_options(rstratix_compute_fortran PRIVATE -O3)
  endif()

  # Runtime linkage. The kernels use no I/O, no allocation and no runtime intrinsics, so
  # the object normally references no libgfortran symbol at all. CMake would still add
  # the Fortran implicit link libraries (-lgfortran -lquadmath, shared) to every
  # executable that links rstratix_core; drop them and link the static archives instead,
  # so packages never depend on libgfortran.so (archives only contribute members that are
  # actually referenced, i.e. normally nothing).
  set(CMAKE_Fortran_IMPLICIT_LINK_LIBRARIES "")
  set(CMAKE_Fortran_IMPLICIT_LINK_DIRECTORIES "")
  if(CMAKE_Fortran_COMPILER_ID STREQUAL "GNU")
    foreach(_rsx_lib gfortran quadmath)
      execute_process(COMMAND ${CMAKE_Fortran_COMPILER} -print-file-name=lib${_rsx_lib}.a
                      OUTPUT_VARIABLE _rsx_path OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
      if(IS_ABSOLUTE "${_rsx_path}" AND EXISTS "${_rsx_path}")
        target_link_libraries(rstratix_compute_fortran INTERFACE "${_rsx_path}")
      endif()
    endforeach()
    target_link_libraries(rstratix_compute_fortran INTERFACE m)
  else()
    message(WARNING "rstratix: Fortran compiler ${CMAKE_Fortran_COMPILER_ID} is not GNU; "
                    "its runtime library is not linked automatically")
  endif()

  set(RSTRATIX_COMPUTE_LIBS rstratix_compute_fortran)
  set(RSTRATIX_COMPUTE_DEFS RSTRATIX_HAVE_FORTRAN=1)
  message(STATUS "rstratix: compute engines: C++ + Fortran (${CMAKE_Fortran_COMPILER_ID} ${CMAKE_Fortran_COMPILER_VERSION})")
else()
  message(STATUS "rstratix: compute engines: C++ only (RSTRATIX_FORTRAN=${RSTRATIX_FORTRAN})")
endif()
unset(_rsx_have_fortran)
unset(_rsx_fortran_mode)
