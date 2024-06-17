cmake_minimum_required(VERSION 3.0.0)

set(GAC_ROBOT_PROTO_VERSION 1.0.0)
project(security_proto VERSION ${GAC_ROBOT_PROTO_VERSION} LANGUAGES CXX)

set(Protobuf_USE_STATIC_LIBS ON)
find_package(Protobuf REQUIRED)
if (PROTOBUF_FOUND)
    message(status "已找到 protobuf")
    message(STATUS "Using Protobuf ${Protobuf_VERSION}")
endif()

file(GLOB security_proto_files ${CMAKE_CURRENT_SOURCE_DIR}/*.proto)
PROTOBUF_GENERATE_CPP(proto_cpp_file proto_h_file ${security_proto_files})

add_library(${PROJECT_NAME} STATIC ${proto_cpp_file} ${proto_h_file})
# add_library(${PROJECT_NAME} SHARED ${proto_cpp_file} ${proto_h_file})

# set(PROTOBUF_STATIC_LIB "${CMAKE_CURRENT_SOURCE_DIR}/lib/protobuf/libprotobuf.a")

target_link_libraries(${PROJECT_NAME} protobuf)
# target_link_libraries(${PROJECT_NAME}  ${PROTOBUF_STATIC_LIB})