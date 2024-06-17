cmake_minimum_required(VERSION 3.10.0)
project(ai_customer_service VERSION 0.1.0 LANGUAGES C CXX)

set(CMAKE_EXE_LINKER_FLAGS "-Wl,--disable-new-dtags,-rpath=$ORIGIN/lib")

add_subdirectory(${CMAKE_CURRENT_SOURCE_DIR}/proto)

add_executable(ai_customer_service main.cpp)

target_include_directories(${PROJECT_NAME} PRIVATE
  ${CMAKE_CURRENT_SOURCE_DIR}/proto
)


target_link_libraries(
    ${PROJECT_NAME}
    mosquitto
    curl
    security_proto
    ssl
    crypto
    pthread
    uuid
    inih
)

