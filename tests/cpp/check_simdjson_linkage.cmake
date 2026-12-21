# A successful parse can mask an ABI mismatch when the two versions happen to
# agree on the layout in use. Check the actual providers of Mach-O imports.
execute_process(COMMAND "${NM}" -um "${IMAGE}" OUTPUT_VARIABLE imports COMMAND_ERROR_IS_FATAL ANY)
if(imports MATCHES "simdjson[^\n]*\\(from libarrow[^\n]*")
    message(FATAL_ERROR "JSON operator bound to Arrow's bundled simdjson in ${IMAGE}: ${CMAKE_MATCH_0}")
endif()
