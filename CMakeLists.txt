cmake_minimum_required(VERSION 3.20)
project(message_queue LANGUAGES CXX)

add_executable(broker src/main.cpp)
target_compile_features(broker PRIVATE cxx_std_20)
set_target_properties(broker PROPERTIES CXX_EXTENSIONS OFF)

enable_testing()
add_test(NAME broker_startup COMMAND broker)
set_tests_properties(broker_startup PROPERTIES PASS_REGULAR_EXPRESSION "Message broker development build")

add_executable(record_test tests/record_test.cpp)
target_include_directories(record_test PRIVATE include)
target_compile_features(record_test PRIVATE cxx_std_20)
set_target_properties(record_test PROPERTIES CXX_EXTENSIONS OFF)
add_test(NAME record_values COMMAND record_test)

add_library(record_codec src/storage/RecordCodec.cpp)
target_include_directories(record_codec PUBLIC include)
target_compile_features(record_codec PUBLIC cxx_std_20)

add_executable(record_codec_test tests/record_codec_test.cpp)
target_link_libraries(record_codec_test PRIVATE record_codec)
set_target_properties(record_codec record_codec_test PROPERTIES CXX_EXTENSIONS OFF)
add_test(NAME record_codec COMMAND record_codec_test)

add_library(append_log src/storage/AppendLog.cpp)
target_link_libraries(append_log PUBLIC record_codec)

add_executable(append_log_test tests/append_log_test.cpp)
target_link_libraries(append_log_test PRIVATE append_log)
set_target_properties(append_log append_log_test PROPERTIES CXX_EXTENSIONS OFF)
add_test(NAME append_log COMMAND append_log_test)

find_package(Threads REQUIRED)
add_library(partition src/broker/Partition.cpp)
target_link_libraries(partition PUBLIC append_log Threads::Threads)

add_executable(partition_test tests/partition_test.cpp)
target_link_libraries(partition_test PRIVATE partition)
set_target_properties(partition partition_test PROPERTIES CXX_EXTENSIONS OFF)
add_test(NAME partition COMMAND partition_test)

add_library(topic src/broker/Topic.cpp)
target_link_libraries(topic PUBLIC partition)

add_executable(topic_test tests/topic_test.cpp)
target_link_libraries(topic_test PRIVATE topic)
set_target_properties(topic topic_test PROPERTIES CXX_EXTENSIONS OFF)
add_test(NAME topic COMMAND topic_test)

add_library(broker_core src/broker/Broker.cpp)
target_link_libraries(broker_core PUBLIC topic)

add_executable(broker_test tests/broker_test.cpp)
target_link_libraries(broker_test PRIVATE broker_core)
set_target_properties(broker_core broker_test PROPERTIES CXX_EXTENSIONS OFF)
add_test(NAME broker_registry COMMAND broker_test)

add_executable(broker_recovery_test tests/broker_recovery_test.cpp)
target_link_libraries(broker_recovery_test PRIVATE broker_core)
set_target_properties(broker_recovery_test PROPERTIES CXX_EXTENSIONS OFF)
add_test(NAME broker_recovery COMMAND broker_recovery_test)

add_library(tcp_server src/network/TcpServer.cpp src/network/FrameIO.cpp src/network/Connection.cpp)
target_include_directories(tcp_server PUBLIC include)
target_compile_features(tcp_server PUBLIC cxx_std_20)
target_link_libraries(broker PRIVATE tcp_server)

add_executable(tcp_server_test tests/tcp_server_test.cpp)
target_link_libraries(tcp_server_test PRIVATE tcp_server)
set_target_properties(tcp_server tcp_server_test PROPERTIES CXX_EXTENSIONS OFF)
add_test(NAME tcp_loopback COMMAND tcp_server_test)
set_tests_properties(tcp_loopback PROPERTIES TIMEOUT 10)

add_executable(nonblocking_socket_test tests/nonblocking_socket_test.cpp)
target_link_libraries(nonblocking_socket_test PRIVATE tcp_server)
set_target_properties(nonblocking_socket_test PROPERTIES CXX_EXTENSIONS OFF)
add_test(NAME nonblocking_socket COMMAND nonblocking_socket_test)
set_tests_properties(nonblocking_socket PROPERTIES TIMEOUT 10)

if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    add_library(epoll src/network/Epoll.cpp)
    target_include_directories(epoll PUBLIC include)
    target_compile_features(epoll PUBLIC cxx_std_20)

    add_executable(epoll_test tests/epoll_test.cpp)
    target_link_libraries(epoll_test PRIVATE epoll tcp_server)
    target_compile_options(epoll_test PRIVATE -UNDEBUG)
    set_target_properties(epoll epoll_test PROPERTIES CXX_EXTENSIONS OFF)
    add_test(NAME epoll_readiness COMMAND epoll_test)
    set_tests_properties(epoll_readiness PROPERTIES TIMEOUT 10)

    add_library(event_loop src/network/EventLoop.cpp)
    target_link_libraries(event_loop PUBLIC epoll tcp_server response_queue)
    add_library(worker_dispatch src/network/WorkerDispatch.cpp)
    target_link_libraries(worker_dispatch PUBLIC event_loop thread_pool protocol_codec)
    set_target_properties(worker_dispatch PROPERTIES CXX_EXTENSIONS OFF)
    add_executable(event_loop_test tests/event_loop_test.cpp)
    target_link_libraries(event_loop_test PRIVATE worker_dispatch)
    target_compile_options(event_loop_test PRIVATE -UNDEBUG)
    set_target_properties(event_loop event_loop_test PROPERTIES CXX_EXTENSIONS OFF)
    add_test(NAME event_loop_clients COMMAND event_loop_test)
    set_tests_properties(event_loop_clients PROPERTIES TIMEOUT 10)
endif()

add_executable(connection_test tests/connection_test.cpp)
target_link_libraries(connection_test PRIVATE tcp_server Threads::Threads)
set_target_properties(connection_test PROPERTIES CXX_EXTENSIONS OFF)
add_test(NAME connection_state COMMAND connection_test)
set_tests_properties(connection_state PROPERTIES TIMEOUT 15)

add_executable(frame_io_test tests/frame_io_test.cpp)
target_link_libraries(frame_io_test PRIVATE tcp_server Threads::Threads)
set_target_properties(frame_io_test PROPERTIES CXX_EXTENSIONS OFF)
add_test(NAME tcp_framing COMMAND frame_io_test)
set_tests_properties(tcp_framing PROPERTIES TIMEOUT 10)

add_library(protocol_codec src/protocol/ProtocolCodec.cpp)
target_include_directories(protocol_codec PUBLIC include)
target_compile_features(protocol_codec PUBLIC cxx_std_20)

add_executable(protocol_codec_test tests/protocol_codec_test.cpp)
target_link_libraries(protocol_codec_test PRIVATE protocol_codec)
set_target_properties(protocol_codec protocol_codec_test PROPERTIES CXX_EXTENSIONS OFF)
add_test(NAME protocol_codec COMMAND protocol_codec_test)

add_executable(publish_codec_test tests/publish_codec_test.cpp)
target_link_libraries(publish_codec_test PRIVATE protocol_codec)
set_target_properties(publish_codec_test PROPERTIES CXX_EXTENSIONS OFF)
add_test(NAME publish_codec COMMAND publish_codec_test)

add_executable(fetch_codec_test tests/fetch_codec_test.cpp)
target_link_libraries(fetch_codec_test PRIVATE protocol_codec)
set_target_properties(fetch_codec_test PROPERTIES CXX_EXTENSIONS OFF)
add_test(NAME fetch_codec COMMAND fetch_codec_test)

add_library(request_dispatcher src/broker/RequestDispatcher.cpp)
target_link_libraries(request_dispatcher PUBLIC broker_core protocol_codec)
target_link_libraries(broker PRIVATE request_dispatcher)

add_library(tcp_client clients/TcpClient.cpp)
target_link_libraries(tcp_client PUBLIC tcp_server protocol_codec)
set_target_properties(tcp_client PROPERTIES CXX_EXTENSIONS OFF)

add_executable(tcp_client_test tests/tcp_client_test.cpp)
target_link_libraries(tcp_client_test PRIVATE tcp_client Threads::Threads)
set_target_properties(tcp_client_test PROPERTIES CXX_EXTENSIONS OFF)
add_test(NAME tcp_client_exchange COMMAND tcp_client_test)
set_tests_properties(tcp_client_exchange PROPERTIES TIMEOUT 10)

add_library(producer clients/Producer.cpp)
target_link_libraries(producer PUBLIC tcp_client)

add_executable(producer_test tests/producer_test.cpp)
target_link_libraries(producer_test PRIVATE producer Threads::Threads)
set_target_properties(producer producer_test PROPERTIES CXX_EXTENSIONS OFF)
add_test(NAME producer_publish COMMAND producer_test)
set_tests_properties(producer_publish PROPERTIES TIMEOUT 10)

add_executable(partition_routing_test tests/partition_routing_test.cpp)
target_link_libraries(partition_routing_test PRIVATE producer Threads::Threads)
set_target_properties(partition_routing_test PROPERTIES CXX_EXTENSIONS OFF)
add_test(NAME partition_routing COMMAND partition_routing_test)
set_tests_properties(partition_routing PROPERTIES TIMEOUT 10)

add_library(consumer clients/Consumer.cpp)
target_link_libraries(consumer PUBLIC tcp_client)

add_executable(consumer_test tests/consumer_test.cpp)
target_link_libraries(consumer_test PRIVATE consumer Threads::Threads)
set_target_properties(consumer consumer_test PROPERTIES CXX_EXTENSIONS OFF)
add_test(NAME consumer_fetch COMMAND consumer_test)
set_tests_properties(consumer_fetch PROPERTIES TIMEOUT 10)

add_executable(dispatch_test tests/dispatch_test.cpp)
target_link_libraries(dispatch_test PRIVATE producer consumer)
add_dependencies(dispatch_test broker)
set_target_properties(request_dispatcher dispatch_test PROPERTIES CXX_EXTENSIONS OFF)
add_test(NAME broker_tcp COMMAND dispatch_test $<TARGET_FILE:broker>)
set_tests_properties(broker_tcp PROPERTIES TIMEOUT 15)

add_library(blocking_queue INTERFACE)
target_include_directories(blocking_queue INTERFACE include)
target_compile_features(blocking_queue INTERFACE cxx_std_20)
target_link_libraries(blocking_queue INTERFACE Threads::Threads)

add_executable(blocking_queue_test tests/blocking_queue_test.cpp)
target_link_libraries(blocking_queue_test PRIVATE blocking_queue)
set_target_properties(blocking_queue_test PROPERTIES CXX_EXTENSIONS OFF)
add_test(NAME blocking_queue COMMAND blocking_queue_test)
set_tests_properties(blocking_queue PROPERTIES TIMEOUT 10)

add_library(thread_pool src/concurrency/ThreadPool.cpp)
target_link_libraries(thread_pool PUBLIC blocking_queue)

add_executable(thread_pool_test tests/thread_pool_test.cpp)
target_link_libraries(thread_pool_test PRIVATE thread_pool)
set_target_properties(thread_pool thread_pool_test PROPERTIES CXX_EXTENSIONS OFF)
add_test(NAME thread_pool COMMAND thread_pool_test)
set_tests_properties(thread_pool PROPERTIES TIMEOUT 10)

if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    add_library(response_queue src/concurrency/ResponseQueue.cpp)
    target_link_libraries(response_queue PUBLIC blocking_queue)
    add_executable(response_queue_test tests/response_queue_test.cpp)
    target_link_libraries(response_queue_test PRIVATE response_queue thread_pool epoll)
    target_compile_options(response_queue_test PRIVATE -UNDEBUG)
    set_target_properties(response_queue response_queue_test PROPERTIES CXX_EXTENSIONS OFF)
    add_test(NAME response_wakeup COMMAND response_queue_test)
    set_tests_properties(response_wakeup PROPERTIES TIMEOUT 10)

    add_library(broker_server src/network/BrokerServer.cpp)
    target_link_libraries(broker_server PUBLIC worker_dispatch request_dispatcher)
    add_executable(broker_server_test tests/broker_server_test.cpp)
    target_link_libraries(broker_server_test PRIVATE broker_server producer consumer)
    target_compile_options(broker_server_test PRIVATE -UNDEBUG)
    set_target_properties(broker_server broker_server_test PROPERTIES CXX_EXTENSIONS OFF)
    add_test(NAME broker_reactor COMMAND broker_server_test)
    set_tests_properties(broker_reactor PROPERTIES TIMEOUT 15)
endif()

# Keep assert checks active even when Release builds define NDEBUG.
foreach(test_target IN ITEMS record_test record_codec_test append_log_test partition_test topic_test broker_test broker_recovery_test tcp_server_test frame_io_test
                             protocol_codec_test publish_codec_test fetch_codec_test dispatch_test tcp_client_test producer_test consumer_test partition_routing_test
                             blocking_queue_test thread_pool_test nonblocking_socket_test connection_test)
    target_compile_options(${test_target} PRIVATE -UNDEBUG)
endforeach()
