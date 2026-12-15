add_test( WorkloadTest.YCSBExecution /root/deneva/build/tests/test_workload [==[--gtest_filter=WorkloadTest.YCSBExecution]==] --gtest_also_run_disabled_tests)
set_tests_properties( WorkloadTest.YCSBExecution PROPERTIES WORKING_DIRECTORY /root/deneva/build/tests SKIP_REGULAR_EXPRESSION [==[\[  SKIPPED \]]==])
set( test_workload_TESTS WorkloadTest.YCSBExecution)
