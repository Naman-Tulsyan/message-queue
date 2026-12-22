cmake_minimum_required(VERSION 3.20)
project(message_queue LANGUAGES CXX)

add_executable(broker src/main.cpp)
target_compile_features(broker PRIVATE cxx_std_20)
set_target_properties(broker PROPERTIES CXX_EXTENSIONS OFF)

enable_testing()
add_test(NAME broker_startup COMMAND broker)
set_tests_properties(broker_startup PROPERTIES
    PASS_REGULAR_EXPRESSION "Message broker development build")

add_executable(record_test tests/record_test.cpp)
target_include_directories(record_test PRIVATE include)
target_compile_features(record_test PRIVATE cxx_std_20)
set_target_properties(record_test PROPERTIES CXX_EXTENSIONS OFF)
add_test(NAME record_values COMMAND record_test)
