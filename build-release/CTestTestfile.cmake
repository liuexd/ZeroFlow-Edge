# CMake generated Testfile for 
# Source directory: /home/cat/projects/ZeroFlow-Edge
# Build directory: /home/cat/projects/ZeroFlow-Edge/build-release
# 
# This file includes the relevant testing commands required for 
# testing this directory and lists subdirectories to be tested as well.
add_test([=[Day1ContractsTest]=] "/home/cat/projects/ZeroFlow-Edge/build-release/test_day1_contracts")
set_tests_properties([=[Day1ContractsTest]=] PROPERTIES  _BACKTRACE_TRIPLES "/home/cat/projects/ZeroFlow-Edge/CMakeLists.txt;109;add_test;/home/cat/projects/ZeroFlow-Edge/CMakeLists.txt;0;")
add_test([=[DagParserTest]=] "/home/cat/projects/ZeroFlow-Edge/build-release/test_dag_parser")
set_tests_properties([=[DagParserTest]=] PROPERTIES  _BACKTRACE_TRIPLES "/home/cat/projects/ZeroFlow-Edge/CMakeLists.txt;118;add_test;/home/cat/projects/ZeroFlow-Edge/CMakeLists.txt;0;")
add_test([=[ShmAllocatorTest]=] "/home/cat/projects/ZeroFlow-Edge/build-release/test_shm_allocator")
set_tests_properties([=[ShmAllocatorTest]=] PROPERTIES  _BACKTRACE_TRIPLES "/home/cat/projects/ZeroFlow-Edge/CMakeLists.txt;127;add_test;/home/cat/projects/ZeroFlow-Edge/CMakeLists.txt;0;")
add_test([=[UdsNodeTest]=] "/home/cat/projects/ZeroFlow-Edge/build-release/test_uds_node")
set_tests_properties([=[UdsNodeTest]=] PROPERTIES  _BACKTRACE_TRIPLES "/home/cat/projects/ZeroFlow-Edge/CMakeLists.txt;136;add_test;/home/cat/projects/ZeroFlow-Edge/CMakeLists.txt;0;")
add_test([=[CoordinatorE2ETest]=] "/home/cat/projects/ZeroFlow-Edge/build-release/test_coordinator_e2e")
set_tests_properties([=[CoordinatorE2ETest]=] PROPERTIES  _BACKTRACE_TRIPLES "/home/cat/projects/ZeroFlow-Edge/CMakeLists.txt;148;add_test;/home/cat/projects/ZeroFlow-Edge/CMakeLists.txt;0;")
add_test([=[TcpTransportTest]=] "/home/cat/projects/ZeroFlow-Edge/build-release/test_tcp_transport")
set_tests_properties([=[TcpTransportTest]=] PROPERTIES  _BACKTRACE_TRIPLES "/home/cat/projects/ZeroFlow-Edge/CMakeLists.txt;157;add_test;/home/cat/projects/ZeroFlow-Edge/CMakeLists.txt;0;")
