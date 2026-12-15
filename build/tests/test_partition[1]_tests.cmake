add_test( PartitionTest.KeyRouting /root/deneva/build/tests/test_partition [==[--gtest_filter=PartitionTest.KeyRouting]==] --gtest_also_run_disabled_tests)
set_tests_properties( PartitionTest.KeyRouting PROPERTIES WORKING_DIRECTORY /root/deneva/build/tests SKIP_REGULAR_EXPRESSION [==[\[  SKIPPED \]]==])
set( test_partition_TESTS PartitionTest.KeyRouting)
