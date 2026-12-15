add_test( ThreadPoolTest.ConcurrentTaskExecution /root/deneva/build/tests/test_thread_pool [==[--gtest_filter=ThreadPoolTest.ConcurrentTaskExecution]==] --gtest_also_run_disabled_tests)
set_tests_properties( ThreadPoolTest.ConcurrentTaskExecution PROPERTIES WORKING_DIRECTORY /root/deneva/build/tests SKIP_REGULAR_EXPRESSION [==[\[  SKIPPED \]]==])
set( test_thread_pool_TESTS ThreadPoolTest.ConcurrentTaskExecution)
