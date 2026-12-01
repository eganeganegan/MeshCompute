cmake_minimum_required(VERSION 3.20)
project(MeshCompute VERSION 1.0.0 LANGUAGES C CXX)
include(GNUInstallDirs)
include(CMakePackageConfigHelpers)
set(MESH_LIBRARY "" CACHE FILEPATH "Absolute path to the built libmeshffi shared library")
if(NOT EXISTS "${MESH_LIBRARY}")
  message(FATAL_ERROR "Build mesh-ffi and provide -DMESH_LIBRARY=/absolute/path/to/libmeshffi")
endif()
install(FILES "${MESH_LIBRARY}" DESTINATION ${CMAKE_INSTALL_LIBDIR})
install(DIRECTORY ../../include/meshcompute DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
get_filename_component(MESH_LIBRARY_NAME "${MESH_LIBRARY}" NAME)
configure_package_config_file(MeshComputeConfig.cmake.in
  "${CMAKE_CURRENT_BINARY_DIR}/MeshComputeConfig.cmake"
  INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/MeshCompute)
write_basic_package_version_file("${CMAKE_CURRENT_BINARY_DIR}/MeshComputeConfigVersion.cmake"
  VERSION ${PROJECT_VERSION} COMPATIBILITY SameMajorVersion)
install(FILES "${CMAKE_CURRENT_BINARY_DIR}/MeshComputeConfig.cmake"
  "${CMAKE_CURRENT_BINARY_DIR}/MeshComputeConfigVersion.cmake"
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/MeshCompute)
