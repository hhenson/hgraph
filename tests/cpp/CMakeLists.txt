if(NOT HGRAPH_WITH_ARROW)
    add_executable(hgraph_runtime_consumer runtime_consumer.cpp)
    target_link_libraries(hgraph_runtime_consumer PRIVATE hgraph::wiring)
    add_test(NAME hgraph.runtime_consumer COMMAND hgraph_runtime_consumer)
    if(WIN32)
        set_tests_properties(hgraph.runtime_consumer PROPERTIES ENVIRONMENT_MODIFICATION
            "PATH=path_list_prepend:$<TARGET_FILE_DIR:hgraph_runtime>")
    endif()
    if(HGRAPH_BUILD_SHARED AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
        add_test(NAME hgraph.runtime_has_no_arrow COMMAND "${CMAKE_COMMAND}"
            "-DREADELF=${CMAKE_READELF}" "-DRUNTIME=$<TARGET_FILE:hgraph_runtime>"
            "-DWIRING=$<TARGET_FILE:hgraph_wiring>" "-DCONSUMER=$<TARGET_FILE:hgraph_runtime_consumer>"
            -P "${CMAKE_CURRENT_SOURCE_DIR}/check_no_arrow.cmake")
    endif()
    return()
endif()

add_executable(hgraph_optional_bundle_test ../install_consumer/optional_bundle_member.cpp)
target_link_libraries(hgraph_optional_bundle_test PRIVATE hgraph::core)
add_test(NAME hgraph.optional_bundle_publication COMMAND hgraph_optional_bundle_test)
hgraph_configure_test_runtime_paths(hgraph.optional_bundle_publication)

add_executable(hgraph_arrow_abi_check arrow_abi_check.cpp)
target_link_libraries(hgraph_arrow_abi_check PRIVATE hgraph::core)
add_test(NAME hgraph.arrow_abi COMMAND hgraph_arrow_abi_check)
hgraph_configure_test_runtime_paths(hgraph.arrow_abi)

add_executable(hgraph_smoke_test
    smoke_test.cpp
)

target_link_libraries(hgraph_smoke_test
    PRIVATE
        hgraph::core
)

hgraph_enable_private_pch(hgraph_smoke_test)
add_test(NAME hgraph.smoke COMMAND hgraph_smoke_test)
hgraph_configure_test_runtime_paths(hgraph.smoke)

add_executable(hgraph_header_compile_check
    header_compile_check.cpp
)

target_link_libraries(hgraph_header_compile_check
    PRIVATE
        hgraph::core
)

hgraph_enable_private_pch(hgraph_header_compile_check)
add_test(NAME hgraph.header_compile_check COMMAND hgraph_header_compile_check)
hgraph_configure_test_runtime_paths(hgraph.header_compile_check)

add_library(hgraph_abi_boundary_producer SHARED
    abi_boundary/producer.cpp
    ${PROJECT_SOURCE_DIR}/src/hgraph/types/type_pointer.cpp
    ${PROJECT_SOURCE_DIR}/src/hgraph/types/metadata/type_record_registry.cpp
    ${PROJECT_SOURCE_DIR}/src/hgraph/types/utils/counted_mutex.cpp
)

target_link_libraries(hgraph_abi_boundary_producer
    PRIVATE
        hgraph::options
)

target_compile_definitions(hgraph_abi_boundary_producer
    PRIVATE
        HGRAPH_ABI_FIXTURE_BUILD
        HGRAPH_STATIC_DEFINE
)

set_target_properties(hgraph_abi_boundary_producer PROPERTIES
    CXX_VISIBILITY_PRESET hidden
    VISIBILITY_INLINES_HIDDEN YES
)

add_executable(hgraph_abi_boundary_test
    abi_boundary/consumer.cpp
)

target_link_libraries(hgraph_abi_boundary_test
    PRIVATE
        hgraph_abi_boundary_producer
        hgraph::core
)

add_test(NAME hgraph.abi_boundary COMMAND hgraph_abi_boundary_test)
hgraph_configure_test_runtime_paths(hgraph.abi_boundary)

if(HGRAPH_BUILD_SHARED)
    add_library(hgraph_standard_binding_boundary_producer SHARED
        standard_binding_boundary/producer.cpp
    )

    target_link_libraries(hgraph_standard_binding_boundary_producer
        PRIVATE
            hgraph::core
    )

    target_compile_definitions(hgraph_standard_binding_boundary_producer
        PRIVATE
            HGRAPH_STANDARD_BINDING_FIXTURE_BUILD
    )

    set_target_properties(hgraph_standard_binding_boundary_producer PROPERTIES
        CXX_VISIBILITY_PRESET hidden
        VISIBILITY_INLINES_HIDDEN YES
    )

    add_executable(hgraph_standard_binding_boundary_test
        standard_binding_boundary/consumer.cpp
    )

    target_link_libraries(hgraph_standard_binding_boundary_test
        PRIVATE
            hgraph_standard_binding_boundary_producer
            hgraph::core
    )

    add_test(NAME hgraph.standard_binding_boundary COMMAND hgraph_standard_binding_boundary_test)
    hgraph_configure_test_runtime_paths(hgraph.standard_binding_boundary)
endif()

add_executable(hgraph_debugger_fixture
    ../debugger/debugger_fixture.cpp
)

target_link_libraries(hgraph_debugger_fixture
    PRIVATE
        hgraph::core
)

hgraph_enable_private_pch(hgraph_debugger_fixture)
if(MSVC)
    # Windows currently runs this as a fixture test, not as a debugger smoke
    # test. Keep symbols without overriding the Release optimisation level.
    target_compile_options(hgraph_debugger_fixture PRIVATE /Zi)
else()
    target_compile_options(hgraph_debugger_fixture PRIVATE -O0 -g)
endif()
add_test(NAME hgraph.debugger_fixture COMMAND hgraph_debugger_fixture)
hgraph_configure_test_runtime_paths(hgraph.debugger_fixture)

if(HGRAPH_ENABLE_DEBUGGER_SMOKE_TESTS AND APPLE)
    find_program(HGRAPH_LLDB_EXECUTABLE lldb)
    if(HGRAPH_LLDB_EXECUTABLE)
        add_test(NAME hgraph.debugger_lldb
            COMMAND "${HGRAPH_LLDB_EXECUTABLE}" --batch
                -o "command script import \"${PROJECT_SOURCE_DIR}/tools/debugger/hgraph_lldb.py\""
                -o "command script import \"${PROJECT_SOURCE_DIR}/tools/debugger/hgraph_lldb_graph.py\""
                -o "command script import \"${PROJECT_SOURCE_DIR}/tests/debugger/hgraph_lldb_smoke.py\""
                -o "breakpoint set --name hgraph_debugger_fixture_stop"
                -o run
                -o hgraph-smoke
                "$<TARGET_FILE:hgraph_debugger_fixture>"
        )
        set_tests_properties(hgraph.debugger_lldb PROPERTIES LABELS debugger TIMEOUT 75)
    endif()
elseif(HGRAPH_ENABLE_DEBUGGER_SMOKE_TESTS AND UNIX)
    find_program(HGRAPH_GDB_EXECUTABLE gdb)
    if(HGRAPH_GDB_EXECUTABLE)
        add_test(NAME hgraph.debugger_gdb
            COMMAND "${HGRAPH_GDB_EXECUTABLE}" --nx --batch
                -ex "set pagination off"
                -ex "source ${PROJECT_SOURCE_DIR}/tools/debugger/hgraph_gdb.py"
                -ex "source ${PROJECT_SOURCE_DIR}/tests/debugger/hgraph_gdb_smoke.py"
                -ex "break hgraph_debugger_fixture_stop"
                -ex run
                -ex hgraph-smoke
                "$<TARGET_FILE:hgraph_debugger_fixture>"
        )
        set_tests_properties(hgraph.debugger_gdb PROPERTIES LABELS debugger TIMEOUT 75)
    endif()
endif()

# Catch2 for the utility test suites.
find_package(Catch2 3 CONFIG QUIET)
if(NOT Catch2_FOUND)
    include(FetchContent)
    FetchContent_Declare(
        Catch2
        GIT_REPOSITORY https://github.com/catchorg/Catch2.git
        GIT_TAG        v3.6.0
        GIT_SHALLOW    TRUE
    )
    FetchContent_MakeAvailable(Catch2)

    # Catch2 3.6 builds itself as C++14 by default, while these tests consume
    # its headers as C++23. On MSVC that makes the headers declare the
    # std::string_view StringMaker without compiling its out-of-line definition
    # into Catch2. Keep the fetched library's feature set consistent with its
    # consumers.
    target_compile_features(Catch2 PRIVATE cxx_std_17)
endif()

add_library(hgraph_test_listener_objects OBJECT
    registry_test_listener.cpp
)
target_link_libraries(hgraph_test_listener_objects
    PRIVATE
        hgraph::core
        Catch2::Catch2
)
hgraph_enable_private_pch(hgraph_test_listener_objects)

function(hgraph_add_test_objects target_name)
    add_library(${target_name} OBJECT ${ARGN})
    target_link_libraries(${target_name}
        PRIVATE
            hgraph::core
            Catch2::Catch2
    )
    if(MSVC)
        target_compile_options(${target_name} PRIVATE /bigobj)
    endif()
    hgraph_enable_private_pch(${target_name})
endfunction()

hgraph_add_test_objects(hgraph_runtime_test_objects
    test_check_output.cpp
    test_concurrent_execution.cpp
    test_lifecycle_observers.cpp
    test_context_node.cpp
    test_endpoint_owner.cpp
    test_evaluation_profiler.cpp
    test_evaluation_trace.cpp
    test_feedback.cpp
    test_global_state.cpp
    test_graph_introspection.cpp
    test_graph_diagnostics.cpp
    test_logger.cpp
    test_node_scheduler.cpp
    test_prepared_native_routes.cpp
    test_push_source_queues.cpp
    test_realtime_execution.cpp
    test_ref_executor.cpp
    test_registry_snapshot.cpp
    test_service_node.cpp
    test_shared_output_node.cpp
    test_simulation_execution.cpp
)

# Keep generated modules independent of the project PCH and standard operator library.
add_executable(hgraph_generated_front_end_test test_generated_front_end.cpp test_logger_header.cpp)
target_link_libraries(hgraph_generated_front_end_test PRIVATE hgraph::wiring Catch2::Catch2WithMain)
add_test(NAME hgraph.generated_front_end COMMAND hgraph_generated_front_end_test)
hgraph_configure_test_runtime_paths(hgraph.generated_front_end)

add_test(NAME hgraph.generated_header_is_light COMMAND "${CMAKE_COMMAND}"
    "-DCOMPILER=${CMAKE_CXX_COMPILER}" "-DMSVC_FRONTEND=${MSVC}"
    "-DINCLUDES=$<TARGET_PROPERTY:hgraph_generated_front_end_test,INCLUDE_DIRECTORIES>"
    "-DDEFINITIONS=$<TARGET_PROPERTY:hgraph_generated_front_end_test,COMPILE_DEFINITIONS>"
    "-DWORK=${CMAKE_CURRENT_BINARY_DIR}/generated-header-probe/$<CONFIG>"
    -P "${CMAKE_CURRENT_SOURCE_DIR}/check_generated_header.cmake")

hgraph_add_test_objects(hgraph_wiring_test_objects
    test_adaptor_wiring.cpp
    test_component.cpp
    test_checkpoint_codec.cpp
    test_component_checkpoint.cpp
    test_component_checkpoint_identity.cpp
    test_optional_ts.cpp
    test_reference_checkpoint.cpp
    test_component_recovery_scenarios.cpp
    test_constant_checkpoint.cpp
    test_context_wiring.cpp
    test_delayed_binding.cpp
    test_erased_wiring.cpp
    test_error_handling.cpp
    test_eval_node.cpp
    test_graph_manifest.cpp
    test_graph_wiring.cpp
    test_key_storage_transparency.cpp
    test_ts_sequence_realization.cpp
    test_ts_window_detached_value.cpp
    test_wiring_inspection.cpp
    test_graph_pruning.cpp
    test_nested_wiring.cpp
    test_operator_calls.cpp
    test_operators.cpp
    test_output_mutation.cpp
    test_race_semantics.cpp
    test_service_push_sources.cpp
    test_service_runtime.cpp
    test_service_wiring.cpp
    test_static_node.cpp
    test_storage_category_resolution.cpp
    test_nested_storage_resolution.cpp
    test_native_bundle.cpp
    test_native_containers.cpp
    test_runtime_spec_conformance.cpp
    test_wiring_contract.cpp
    test_type_arguments.cpp
    test_type_resolution.cpp
    test_wiring_observers.cpp
)

hgraph_add_test_objects(hgraph_stdlib_test_objects
    lift/test_lift.cpp
    test_audit_behavior.cpp
    test_collection_nodes.cpp
    test_window_expiry_service.cpp
    test_window_expiry_queue.cpp
    test_operator_contracts.cpp
    test_binary_atoms.cpp
    test_binary_codec.cpp
    test_binary_session.cpp
    test_binary_profiles.cpp
    distributed_worker_recipes.cpp
    test_distributed_boundary.cpp
    test_distributed_child.cpp
    test_distributed_map.cpp
    test_distributed_map_shapes.cpp
    test_distributed_map_checkpoint.cpp
    test_recovery_benchmark.cpp
    test_distributed_protocol.cpp
    test_distributed_transport.cpp
    test_distributed_worker.cpp
    test_partitioned_delta.cpp
    test_externally_driven_executor.cpp
    test_worker_graph_checkpoint.cpp
    test_const_eval.cpp
    test_type_names.cpp
    test_data_frame_operators.cpp
    test_cs_field_projection.cpp
    test_dispatch.cpp
    test_engine_control.cpp
    test_format_string.cpp
    test_executor_activity.cpp
    test_spawn.cpp
    test_spawn_checkpoint.cpp
    test_lower.cpp
    test_map.cpp
    test_wired_fn_identity.cpp
    wired_fn_identity_peer.cpp
    test_deferred_map.cpp
    test_dynamic_map_checkpoint.cpp
    test_mesh.cpp
    test_compiled_reduce_mesh.cpp
    test_mesh_checkpoint.cpp
    test_reduce.cpp
    test_reduce_checkpoint.cpp
    test_std_nodes.cpp
    test_std_operators.cpp
    test_map_key_connections.cpp
    test_std_type_registration.cpp
    test_sampled_move.cpp
    test_saved_reference_expiry.cpp
    test_switch.cpp
    test_keyed_forwarding.cpp
    test_non_keyed_forwarding.cpp
    test_switch_arguments.cpp
    test_temporal_operators.cpp
    test_tsl_nodes.cpp
    test_tss_nodes.cpp
)

hgraph_add_test_objects(hgraph_value_test_objects
    test_collection_membership.cpp
    test_any_value.cpp
    test_bundle_builder.cpp
    test_compact_storage.cpp
    test_environment.cpp
    test_intern_table.cpp
    test_memory_utils.cpp
    test_mutable_list.cpp
    test_mutable_map.cpp
    test_mutable_set.cpp
    test_observer_sets.cpp
    test_ts_data_clear_lifetime.cpp
    test_optional_value.cpp
    test_plan_factories.cpp
    test_runtime_value_view.cpp
    test_schema_examples.cpp
    test_scope.cpp
    test_shared_value.cpp
    test_small_dense_ptr_map.cpp
    test_slot_utils.cpp
    test_stable_slot_representation_prototype.cpp
    test_specialized_views.cpp
    test_static_schema.cpp
    test_temporal.cpp
    test_reference_withdrawal.cpp
    test_time_series_reference.cpp
    test_table_recorder.cpp
    test_ts_delta.cpp
    test_ts_checkpoint.cpp
    test_ts_output_checkpoint.cpp
    test_ts_window_checkpoint.cpp
    test_ts_endpoint_visitor.cpp
    test_ts_input.cpp
    test_target_link_ownership.cpp
    test_ts_target_link_projection.cpp
    test_ts_output.cpp
    test_sentinel_ops.cpp
    test_ts_type_ref.cpp
    test_ts_schemas.cpp
    test_type_erasure_layout.cpp
    test_type_record.cpp
    test_type_pointer.cpp
    test_dict_delta_key_set.cpp
    test_delta_bundle_to_string_parity.cpp
    test_tsd_proxy.cpp
    test_tsd_proxy_sparse.cpp
    test_python_ops.cpp
    test_ref_projection_locks.cpp
    test_reference_transparency_owners.cpp
    test_type_registry.cpp
    test_value.cpp
    test_writable_elements.cpp
    test_value_builder.cpp
    test_value_layouts.cpp
    test_value_visitor.cpp
    test_value_types.cpp
)

hgraph_add_test_objects(hgraph_record_test_objects
    test_json.cpp
    test_json_operators.cpp
    test_record_replay.cpp
    test_operator_installers.cpp
    test_record_replay_config.cpp
    test_recording_columns.cpp
    test_table.cpp
    test_table_round_trip.cpp
)

# A worker program for the distributed tests.
#
# RFC 0037's bootstrap rule is that a worker rebuilds its child from a
# registration BOTH programs link, which is why the recipes translation unit is
# compiled into this executable as well as into the test suite. In an ordinary
# application the caller and the worker are one program launched twice; here
# the caller's main belongs to Catch2, so the worker needs its own.
add_executable(hgraph_distributed_worker_host
    distributed_worker_host.cpp
    distributed_worker_recipes.cpp
    spawn_worker_recipes.cpp
)
target_link_libraries(hgraph_distributed_worker_host PRIVATE hgraph::core)
hgraph_enable_private_pch(hgraph_distributed_worker_host)

# The tests spawn that program by path, and must not be able to run against a
# stale one. Tests that run away from this build directory give a path relative
# to CTest's working directory instead.
set(HGRAPH_TEST_WORKER_PROGRAM "$<TARGET_FILE:hgraph_distributed_worker_host>"
    CACHE STRING "Path of the worker program compiled into the tests")
target_compile_definitions(hgraph_stdlib_test_objects PRIVATE
    HGRAPH_TEST_WORKER_PROGRAM="${HGRAPH_TEST_WORKER_PROGRAM}"
)
add_dependencies(hgraph_stdlib_test_objects hgraph_distributed_worker_host)

set(HGRAPH_TEST_OBJECT_LIBS
    hgraph_runtime_test_objects
    hgraph_wiring_test_objects
    hgraph_stdlib_test_objects
    hgraph_value_test_objects
    hgraph_record_test_objects
)

if(HGRAPH_ENABLE_PYTHON_USER_NODES AND NOT HGRAPH_BUILD_PYTHON_BINDINGS)
    # RFC 0035 acceptance criterion 3: the standalone ``python-user-nodes``
    # preset converts through the table the bridge registers at load, with
    # no ``_hgraph`` module. The test embeds an isolated interpreter and
    # needs the home of the interpreter the build links (its stdlib).
    execute_process(
        COMMAND "${Python_EXECUTABLE}" -c "import sys; print(sys.base_prefix)"
        OUTPUT_VARIABLE _hgraph_test_python_home
        OUTPUT_STRIP_TRAILING_WHITESPACE
        COMMAND_ERROR_IS_FATAL ANY
    )
    file(TO_CMAKE_PATH "${_hgraph_test_python_home}" _hgraph_test_python_home)
    execute_process(
        COMMAND "${Python_EXECUTABLE}" -c "import sysconfig; print(sysconfig.get_paths()['purelib'])"
        OUTPUT_VARIABLE _hgraph_test_python_site
        OUTPUT_STRIP_TRAILING_WHITESPACE
        COMMAND_ERROR_IS_FATAL ANY
    )
    file(TO_CMAKE_PATH "${_hgraph_test_python_site}" _hgraph_test_python_site)
    hgraph_add_test_objects(hgraph_python_test_objects
        test_python_user_nodes_conversion.cpp
    )
    target_compile_definitions(hgraph_python_test_objects PRIVATE
        HGRAPH_TEST_PYTHON_HOME="${_hgraph_test_python_home}"
        HGRAPH_TEST_PYTHON_SITE="${_hgraph_test_python_site}"
    )
    list(APPEND HGRAPH_TEST_OBJECT_LIBS hgraph_python_test_objects)
endif()

function(hgraph_add_test_executable target_name)
    add_executable(${target_name}
        $<TARGET_OBJECTS:hgraph_test_listener_objects>
        ${ARGN}
    )
    target_link_libraries(${target_name}
        PRIVATE
            hgraph::core
            Catch2::Catch2WithMain
            ${_hgraph_arrow_targets}
    )
    hgraph_enable_private_pch(${target_name})
endfunction()

set(_hgraph_unit_test_objects)
foreach(_hgraph_test_domain IN LISTS HGRAPH_TEST_OBJECT_LIBS)
    list(APPEND _hgraph_unit_test_objects $<TARGET_OBJECTS:${_hgraph_test_domain}>)
endforeach()
hgraph_add_test_executable(hgraph_unit_tests ${_hgraph_unit_test_objects})

foreach(_hgraph_test_domain IN LISTS HGRAPH_TEST_OBJECT_LIBS)
    string(REPLACE "hgraph_" "" _hgraph_domain_name "${_hgraph_test_domain}")
    string(REPLACE "_test_objects" "" _hgraph_domain_name "${_hgraph_domain_name}")
    hgraph_add_test_executable("hgraph_unit_tests_${_hgraph_domain_name}"
        $<TARGET_OBJECTS:${_hgraph_test_domain}>
    )
endforeach()

if(APPLE)
    # Check the Mach-O image that actually links the dynamic JSON operators.
    if(HGRAPH_BUILD_SHARED)
        set(_json_image hgraph_stdlib)
    else()
        set(_json_image hgraph_unit_tests_record)
    endif()
    add_test(NAME hgraph.simdjson_linkage COMMAND "${CMAKE_COMMAND}"
        "-DNM=${CMAKE_NM}" "-DIMAGE=$<TARGET_FILE:${_json_image}>"
        -P "${CMAKE_CURRENT_SOURCE_DIR}/check_simdjson_linkage.cmake")
endif()

# Integration tier: real worker processes, and thread hangs, under wall-clock
# deadlines; and pipelines that join operators of different families. Kept out of
# HGRAPH_TEST_OBJECT_LIBS, so no unit-test executable runs these cases. CTest
# labels them: ``ctest -L integration`` selects them, ``-LE integration`` leaves
# them out.
#
# Hang guard only: these cases wait on events, so a regression would otherwise
# block the run. Far above any real duration; no test depends on the value.
set(HGRAPH_TEST_HANG_TIMEOUT 300)
hgraph_add_test_objects(hgraph_integration_test_objects
    test_frame_pipelines.cpp
    test_push_source_stop.cpp
    test_spawn_process_failures.cpp
)
target_compile_definitions(hgraph_integration_test_objects PRIVATE
    HGRAPH_TEST_WORKER_PROGRAM="${HGRAPH_TEST_WORKER_PROGRAM}"
)
add_dependencies(hgraph_integration_test_objects hgraph_distributed_worker_host)
hgraph_add_test_executable(hgraph_integration_tests $<TARGET_OBJECTS:hgraph_integration_test_objects>)

add_executable(hgraph_json_perf
    json_perf.cpp
)

target_link_libraries(hgraph_json_perf
    PRIVATE
        hgraph::core
)

hgraph_enable_private_pch(hgraph_json_perf)

if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    # json_perf.cpp replaces the global operator new/delete with malloc/free
    # to count allocations; GCC pairs an inlined replaced new with the free
    # inside the replaced delete and reports a spurious mismatched-new-delete.
    target_compile_options(hgraph_json_perf PRIVATE -Wno-mismatched-new-delete)
endif()

# Manual observer scaling benchmark, including allocation-failure guards.
# Register the deterministic allocation-failure checks in CTest without the timing benchmark.
add_executable(hgraph_observer_perf observer_perf.cpp)
target_link_libraries(hgraph_observer_perf PRIVATE hgraph::core)
hgraph_enable_private_pch(hgraph_observer_perf)
if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    target_compile_options(hgraph_observer_perf PRIVATE -Wno-mismatched-new-delete)
endif()
if(NOT (WIN32 AND HGRAPH_BUILD_SHARED))
    add_test(NAME hgraph.observer_allocation_failure COMMAND hgraph_observer_perf --check-only)
    hgraph_configure_test_runtime_paths(hgraph.observer_allocation_failure)
endif()

# Replaces the global operator new, so it needs its own executable.
if(NOT (WIN32 AND HGRAPH_BUILD_SHARED))
    add_executable(hgraph_push_source_stop_allocation push_source_stop_allocation.cpp)
    target_link_libraries(hgraph_push_source_stop_allocation PRIVATE hgraph::core)
    hgraph_enable_private_pch(hgraph_push_source_stop_allocation)
    if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
        target_compile_options(hgraph_push_source_stop_allocation PRIVATE -Wno-mismatched-new-delete)
    endif()
    add_test(NAME hgraph.push_source_stop_allocation COMMAND hgraph_push_source_stop_allocation)
    hgraph_configure_test_runtime_paths(hgraph.push_source_stop_allocation)
    set_tests_properties(hgraph.push_source_stop_allocation PROPERTIES TIMEOUT ${HGRAPH_TEST_HANG_TIMEOUT})
endif()

# Manual sparse/dense dictionary-reference proxy benchmark with value checks.
add_executable(hgraph_tsd_proxy_perf tsd_proxy_perf.cpp)
target_link_libraries(hgraph_tsd_proxy_perf PRIVATE hgraph::core)
hgraph_enable_private_pch(hgraph_tsd_proxy_perf)

# What dmap_ costs (RFC 0037 criterion 9). Its own worker program, so it needs
# no companion executable -- which is also the shape a host application has.
add_executable(hgraph_distributed_perf distributed_perf.cpp)
target_link_libraries(hgraph_distributed_perf PRIVATE hgraph::core)
hgraph_enable_private_pch(hgraph_distributed_perf)

add_executable(hgraph_type_erasure_perf
    type_erasure_perf.cpp
)

target_link_libraries(hgraph_type_erasure_perf
    PRIVATE
        hgraph::core
)

hgraph_enable_private_pch(hgraph_type_erasure_perf)

add_executable(hgraph_stable_slot_representation_perf
    stable_slot_representation_perf.cpp
)

target_link_libraries(hgraph_stable_slot_representation_perf
    PRIVATE
        hgraph::core
)

hgraph_enable_private_pch(hgraph_stable_slot_representation_perf)

# Catch2's subproject build exports its extras module path only to its
# FETCHER's scope; when another directory (an extension's test suite)
# fetched it first, resolve the module path here explicitly.
if(catch2_SOURCE_DIR)
    list(APPEND CMAKE_MODULE_PATH "${catch2_SOURCE_DIR}/extras")
elseif(Catch2_SOURCE_DIR)
    list(APPEND CMAKE_MODULE_PATH "${Catch2_SOURCE_DIR}/extras")
endif()
include(Catch)
if(WIN32 AND HGRAPH_USE_PYARROW_ARROW)
    catch_discover_tests(hgraph_unit_tests
        DL_PATHS ${HGRAPH_PYARROW_RUNTIME_DIRS}
    )
    catch_discover_tests(hgraph_integration_tests
        PROPERTIES LABELS integration TIMEOUT ${HGRAPH_TEST_HANG_TIMEOUT}
        DL_PATHS ${HGRAPH_PYARROW_RUNTIME_DIRS}
    )
else()
    catch_discover_tests(hgraph_unit_tests)
    catch_discover_tests(hgraph_integration_tests PROPERTIES LABELS integration TIMEOUT ${HGRAPH_TEST_HANG_TIMEOUT})
endif()
