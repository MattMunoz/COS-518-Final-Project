add_test( TwoPhaseCommitTest.GlobalCommitWorkflow /root/deneva/build/tests/test_2pc [==[--gtest_filter=TwoPhaseCommitTest.GlobalCommitWorkflow]==] --gtest_also_run_disabled_tests)
set_tests_properties( TwoPhaseCommitTest.GlobalCommitWorkflow PROPERTIES WORKING_DIRECTORY /root/deneva/build/tests SKIP_REGULAR_EXPRESSION [==[\[  SKIPPED \]]==])
set( test_2pc_TESTS TwoPhaseCommitTest.GlobalCommitWorkflow)
