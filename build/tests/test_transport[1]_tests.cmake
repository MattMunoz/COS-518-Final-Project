add_test( TransportTest.LoopbackPacketSendReceive /root/deneva/build/tests/test_transport [==[--gtest_filter=TransportTest.LoopbackPacketSendReceive]==] --gtest_also_run_disabled_tests)
set_tests_properties( TransportTest.LoopbackPacketSendReceive PROPERTIES WORKING_DIRECTORY /root/deneva/build/tests SKIP_REGULAR_EXPRESSION [==[\[  SKIPPED \]]==])
set( test_transport_TESTS TransportTest.LoopbackPacketSendReceive)
