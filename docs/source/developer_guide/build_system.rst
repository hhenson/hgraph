Build System
============

Goals
-----

- CMake is the primary build system.
- The default configure path builds C++ without requiring Python.
- ``pyproject.toml`` drives Python packaging and the optional Python bridge.
- Public C++ consumers should depend on ``hgraph::core``.

Current Targets
---------------

``hgraph_options``
    Interface target for C++ standard, warnings, include paths, sanitizer flags, and common compile definitions.
    Enabled sanitizers also instrument every locally compiled target, including
    standalone language tools and built dependencies, so shared standard-library
    container implementations use consistent instrumentation.

``hgraph_core``
    Core runtime target. This is exported publicly as ``hgraph::core``.

With ``BUILD_TESTING`` and ``HGRAPH_ENABLE_DEBUGGER_SMOKE_TESTS`` enabled on
Unix, the runtime also emits debug information. Debugger navigation needs
endpoint and notification-target types defined outside the test fixture.
Release optimization and IPO remain enabled; normal builds are unaffected.

Third-Party Dependencies
------------------------

Arrow is the native table, series, and numerical-reduction substrate. The
default build uses Arrow, Arrow Compute and Arrow Acero. Wheels resolve these
libraries from PyArrow. Standalone C++ builds use their CMake packages.

Configure with ``-DHGRAPH_WITH_ARROW=OFF`` for a native runtime and wiring SDK
that builds and runs without Arrow. Link to ``hgraph::wiring`` for graph
construction or ``hgraph::runtime`` for execution. This configuration omits
Frame, Series, table codecs, the standard library, Python and the bundled
extensions. Graph diagnostics retain their JSON representation. Binary blocks
use uncompressed storage and report an error when reading compressed input.

Starting with hgraph 0.8.39, Python wheels require PyArrow 26
(``pyarrow>=26,<27``). Core and all extension wheels are built against the same
Arrow 26 C++ ABI; widening the Python dependency range to include Arrow 25
would not make those native libraries compatible. Upgrade the installed
extension packages alongside core. Extension builds require the hgraph 0.8.39
SDK or newer (0.9.38 for ``hgraph-persistence``, which uses table codec
functions added in that release), and the wheel's installed CMake package
rejects an interpreter whose PyArrow ABI differs from the producer's.

Standalone native builds can still use the separately pinned Conan Arrow
dependency. All libraries linked into one process must use one Arrow ABI.
Arrow 26 supplies S3 in a separate ``arrow_s3`` library. Persistence resolves
that library and Parquet beside its selected Arrow runtime; Linux wheel repair
leaves those libraries to the PyArrow dependency. A static Arrow 26 SDK must
provide its matching ``ArrowS3::arrow_s3_static`` target when S3 is enabled.

Boost.Math supplies the correlation kernel used by ``hgraph-analytics``. The
extension uses an installed ``boost_math`` package at version 1.90 or newer
when available, otherwise it fetches the pinned standalone Boost.Math release.
The header-only target is private to the analytics build and does not add a
Boost dependency to installed consumers.

``simdjson`` **requires version 4.5 or newer** — ``json_impl.cpp`` uses
``simdjson::dom::element_type::BIGINT``, which first appeared in 4.5. Wheel
builds (``HGRAPH_BUILD_PYTHON_BINDINGS=ON``) fetch a pinned release (currently
v4.6.4) and link it statically. Native builds prefer a system package and fetch it if missing;
``HGRAPH_FETCH_SIMDJSON=ON`` forces fetching. System discovery uses ``find_package(simdjson CONFIG REQUIRED)`` followed by an explicit
``simdjson_VERSION`` check, which rejects older distro packages (Ubuntu 24.04
ships 3.x) at configure time instead of failing mid compile. The check is
explicit rather than a ``find_package`` version argument because simdjson's
package version file uses same-minor compatibility (requesting 4.5 would
reject 4.6.x). The installed ``hgraphConfig.cmake`` carries the same floor.

On macOS, PyArrow's ``libarrow`` can export its own copy of simdjson. Link
the selected simdjson before Arrow so the JSON operators use the library
that matches their headers. Static SDK consumers should link ``hgraph::core``
before any explicit Arrow targets. The ``hgraph.simdjson_linkage`` test
checks for imports from Arrow even when parsing happens to succeed.

``HGRAPH_WARNINGS_AS_ERRORS`` applies to this project's targets only;
third-party dependencies such as simdjson build with their own flags and are
not expected to be warning-clean under ours.

Language compiler and native-module packaging are maintained in the separate
`hgraph_lang project <https://github.com/hhenson/hgraph_lang>`_, which consumes
this SDK through its installed public CMake package.

Translation-Unit Budget
-----------------------

Compiler memory, not source size, is what bounds build parallelism on the
hosted CI runners (3 cores and 7 GB on macOS arm64; the workflows pass
``--parallel`` explicitly rather than taking Ninja's cores + 2 default).
The operator registration files are the heaviest library translation
units in the tree because each registered overload instantiates its wiring
plan; :doc:`operators` ("Registration translation units") gives the layout
rule that keeps every one of them — the std families and the extension
registrations alike — under **1 GB peak compiler memory** at ``-O3`` with
thin LTO and the private precompiled headers.

Measure against a configured and built tree — the precompiled headers must
exist — with ``tools/measure_tu_cost.py``, which replays each compile
command and records the compiler's peak resident set size::

   cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
       -DCMAKE_EXPORT_COMPILE_COMMANDS=ON
   cmake --build build
   python tools/measure_tu_cost.py build --filter lib/std/operators \
       --budget 1024 --exempt data_frame_impl.cpp

Reference figures (GCC 14, Linux x86_64, ``HGRAPH_BUILD_SHARED=ON``): an
impl header alone costs 0.5–0.7 GB (the Arrow-backed families are the
heavier end) and each registered overload adds 5–8 MB. The single-file
families measured 1.05–1.73 GB before the split; the split registration
files sit between 0.7 and 0.95 GB (``hgraph-analytics``'s
``statistics.cpp`` went from 1.25 GB to three files of at most 0.95 GB).
``data_frame_impl.cpp`` (about 1.1 GB) is Arrow header weight rather than
registrations and is the one documented exception — ``--exempt`` reports it
without failing the run — and it still leaves three parallel jobs well
inside the runner's memory.

The Catch2 suites are heavier than any library unit because every wired
test graph instantiates its plans: ``tests/cpp/test_std_operators.cpp``
peaks at about 2.3 GB, ``test_map.cpp`` at 1.6 GB, and a further eight
suites sit between 1.1 and 1.5 GB (run the tool without ``--filter`` for
the list). They are outside the registration budget — a packaged build
(``BUILD_TESTING=OFF``) never compiles them — and they set the parallelism
of the ``BUILD_TESTING=ON`` workflow jobs: two jobs on the 7 GB macOS
runners, four on the 16 GB Linux runners. Splitting the largest suites by
operator family would let those jobs use every core. The
:ref:`self-hosted Linux runner <self-hosted-linux-runner>` does not have that
constraint and builds with every core: a full ``BUILD_TESTING=ON`` build with
all extensions at 128 parallel jobs measured about 75 GB peak.

Version Header
--------------

``include/hgraph/version.h`` is generated from ``include/hgraph/version.h.in`` into the CMake build tree. The generated include directory appears before the source include directory so normal includes resolve to the configured header.

The header carries two versions (RFC 0032):

- ``hgraph::version_string`` is the **API version**, ``project(hgraph
  VERSION ...)``. ``hgraphConfigVersion.cmake`` checks it with
  ``SameMajorVersion`` and ``python/tests/test_packaging.py`` pins it.
- ``hgraph::release_version_string`` is the **release version**, the bare
  git tag that ``release_readiness.rst`` makes the version authority. It is
  taken from the ``HGRAPH_RELEASE_VERSION`` cache variable when set;
  otherwise from ``git describe --tags --match "[0-9]*"`` in a git checkout
  (an exact tag gives ``0.8.22``, a later commit ``0.8.22-61-g7b9ebd691``);
  otherwise ``<api>-dev``. Package builds from a release tarball pass it
  explicitly (``-DHGRAPH_RELEASE_VERSION=0.8.23``). ``hgl --version`` and
  the Conan recipe report this version; ``hgraph_smoke_test`` asserts it is
  stamped.

Python Releases
---------------

The Python distribution is published to the ``hgraph`` PyPI project. Version
0.8.0 is the first C++-first release; the Python-first implementation remains
maintained on ``release/0.5`` and is installed separately only as a pinned
compatibility oracle.

``.github/workflows/release-wheels.yml`` builds one ``cp312-abi3`` wheel for Linux x86_64,
Windows x86_64, and Apple Silicon macOS, then installs each platform wheel under
CPython 3.12, 3.13, and 3.14. A bare tag matching ``x.x.x`` publishes the tested
core, Kafka, analytics, web, and persistence wheels and source distributions
through PyPI trusted publishing.

Each platform publishes its core wheel first. Core compatibility tests start
immediately under Python 3.12, 3.13, and 3.14, while independent Kafka,
analytics, web, and persistence jobs build against that exact core SDK in
parallel. Each extension job audits its wheel and runs its own suite before
uploading the artifact. No extension job waits for another.
Build concurrency stays within each runner's existing compiler-memory budget;
parallel extensions use separate jobs and runners.

After the platform's extension jobs finish, the combined compatibility gate
still installs all six wheels and runs the core and extension suites in one
interpreter for each supported Python version. This catches shared-registry,
duplicate-test-name, and cross-extension lifecycle problems before publishing.
Standalone C++ validation runs independently in
``.github/workflows/native-cpp.yml``. It covers native Linux and macOS builds,
plus a fully optimized Linux shared-library build with IPO, the complete native
test suite, installation, and downstream core, Kafka, analytics, web, and
persistence SDK consumers. This deliberately expensive validation remains visible on pull
requests and ``main`` without delaying or gating publication of wheel artifacts.

The bare tag supplies the shared release version, including any prerelease
suffix. Fresh core wheel builds pass it to CMake as ``HGRAPH_RELEASE_VERSION``.
A successful push build for the same commit can supply the distributions
only when all three core SDKs already carry the tag and its full commit hash.
Otherwise the workflow rebuilds and tests the distributions for the tag.

Before restamping, ``verify-core`` checks the downloaded set again for both
fresh and reused builds. It requires one core wheel per platform and one
core source archive. Wheel filenames and metadata, the source archive name,
``PKG-INFO`` and ``pyproject.toml`` must all identify ``hgraph`` at ``0.0.0``.
This prevents two input versions from overwriting the same tagged file.

After restamping, ``verify-core`` checks the tagged source archive name and
both source metadata files against the tag. It installs each core wheel
into a separate directory and checks its distribution version and the
``release_version_string`` and ``git_commit_hash`` fields in the installed
``include/hgraph/version.h``. All five publishers wait for this check. Only
the core wheels ship that generated header. Extension wheels consume the core
SDK, and source distributions contain no generated SDK.

Each extension publisher downloads its own ``<package>-distribution-*`` set
and runs the same two-sided check with
``tools/verify_extension_distribution.py``. Before restamping, the set must be
exactly one source archive and one ``cp312-abi3`` wheel per release platform
(Linux manylinux, macOS arm64, Windows), all named ``hgraph-<extension>`` at
``0.0.0`` in their filenames, wheel ``METADATA`` and ``WHEEL`` tags,
``PKG-INFO`` and ``pyproject.toml``. A missing platform, a duplicate platform,
a stale version, another package's artifact or any other file fails the job
before a file is rewritten. After restamping, the same check runs against the
tag and must pass before the PyPI publish step. ``restamp_distribution.py``
also refuses any set in which two inputs (for example synthetic ``0.0.0`` and
``0.9.35`` builds of one wheel) would become the same tagged filename, so one
cannot silently replace the other.

The CMake ``project(VERSION)`` declarations identify the native API line.
The release's numeric core may not predate any native API version.
``pyproject.toml`` therefore uses ``0.0.0`` as an explicit untagged-artifact
sentinel; it is never the version published to PyPI.  CMake's numeric
``project(VERSION)`` and ``docs/source/conf.py`` track the current C++ API line
independently.  Packaging tests enforce these relationships and the release
workflow validates the tag syntax and rejects a version already present for
any published package on PyPI. Every package the workflow publishes must appear
in ``RELEASE_PACKAGES``; the publish jobs gate on that validation, so a
distribution missing from it would be published unvalidated and a collision
would fail the tag part-way through. The PyPI trusted publishers are bound to the
``release-wheels.yml`` workflow and
the GitHub ``release`` environment.

The macOS build uses the current system Clang from the latest Apple Silicon
runner image with a macOS 26 deployment target (ruling 2026-09-19: support the
current macOS and its predecessor, nothing earlier). The floor is not
arbitrary: libc++ marks parts of C++23 unavailable below it -- the
floating-point ``std::from_chars`` is "introduced in macOS 26.0" -- and a
machine on 26 or later compiles such code happily, so only the wheel job, which
pins the target, ever saw the error. With the floor at 26 the wheel is built
against the same library surface developers and the ``macos-26`` native leg
already use.

.. _self-hosted-linux-runner:

Self-hosted Linux runner
------------------------

The heavy Linux validation jobs can run on a self-hosted build host instead of
GitHub's hosted runners. Routing is opt-in: unless the repository variable
``HGRAPH_SELF_HOSTED`` is ``true``, every job stays on ``ubuntu-24.04``.
Clearing it is also the fallback when the host is down, because a job aimed
at an offline self-hosted runner waits in the queue rather than failing over.

The routed jobs are the Linux legs of ``native-cpp`` and ``language``,
``native-shared-install``, the docs ``doctest`` and the packaging
``container`` image. Each selects its runner
with the same expression (the matrix jobs also require
``matrix.os == 'ubuntu-24.04'`` and fall back to ``matrix.os``)::

   runs-on: ${{ vars.HGRAPH_SELF_HOSTED == 'true'
                && !github.event.pull_request.head.repo.fork
                && fromJSON('["self-hosted","linux","x64","hg-build"]')
                || 'ubuntu-24.04' }}

Self-hosted native and language jobs respect ``HGRAPH_BUILD_PARALLELISM``;
without a cap they use the available CPU count. The native shared-install job
uses the same cap. ``HGRAPH_TEST_PARALLELISM`` controls their test concurrency,
with self-hosted defaults of eight native tests and six language tests.
Hosted jobs retain their existing limits. ``CMAKE_BUILD_PARALLEL_LEVEL`` carries
the build cap into nested SDK consumer builds. Self-hosted native and language
jobs use sccache 0.16 or newer and set ``TOKIO_WORKER_THREADS=2``. The released
Linux client can otherwise create a CPU-sized thread pool for every compiler
invocation, exhausting the shared account's task limit when builds overlap. This limit bounds cache-client threads, not compiler workers. Start the
cache server before parallel compilation so concurrent clients do not each
try to start a server.
Micromamba's binary and root
prefix live under ``RUNNER_TEMP`` so a later job can install them afresh even
when an earlier job was cancelled. Native and language jobs also set ``TMPDIR``
to ``RUNNER_TEMP`` on self-hosted runners, keeping test files separate from
other host users and clearing them between jobs.

Release artifacts never come from the self-hosted host. ``release-wheels.yml``
is not routed at all, because a tag can reuse the wheels that the push run of
the same commit built (``reuse-build``). Routing that push build would
therefore route the release. The parity campaign shards and every job with a
write scope also stay on hosted runners.

A job whose native artifact another job installs runs where that consumer
runs. The self-hosted host has a newer libc than ``ubuntu-24.04``, and a
binary linked there can require symbol versions the hosted image lacks. The
nightly parity ``build-candidate`` was routed until 2026-09-23, when its wheel
failed to import on every hosted campaign shard (``GLIBC_ABI_GNU2_TLS`` not
found) and the publisher filed each recipe as a parity issue. It is no longer
routed, and the campaign now refuses to start against a candidate that cannot
import hgraph (:doc:`parity_testing`).

Two independent checks keep fork pull requests off the host. The routing
expression sends them to a hosted runner, but a ``pull_request`` run uses the
workflow file from the pull request itself, so a fork could edit that
expression. The host therefore also runs a job-started hook
(``ACTIONS_RUNNER_HOOK_JOB_STARTED``). The hook rejects every job except a
``push``, ``workflow_dispatch`` or ``schedule`` event of this repository, or
a pull request whose head branch is in this repository. The repository also
requires approval before workflows run for any outside contributor.

The hook entry point must be a ``.sh``, ``.js`` or ``.ps1`` file supported by
the runner. A shell wrapper may delegate its policy check to Python. On a
rejected event, terminate that job's ``Runner.Worker`` process before workflow
steps can execute: returning a nonzero status alone still permits steps using
``failure()`` or ``always()``. Validate both permitted events and rejected
fork events, including an unconditional follow-up step.

The runner account cannot install software, so the host provides:

- an unprivileged runner account registered with the ``hg-build`` label;
- GCC 14 as ``gcc-14``/``g++-14`` and ``pipx`` on ``PATH``, which the
  workflows assume as they do on GitHub's image;
- rootless Docker for the runner account, reachable through ``DOCKER_HOST``,
  for the container jobs and the S3 and Kafka conformance services;
- the job-started hook, owned by root so the runner account cannot modify it;
- CPU, I/O and memory limits on the runner service and the runner account's
  slice, so CI stays within the host's aggregate budget.

Concurrent runner instances
~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a separate ``hg-language`` runner for the Linux language job; retain
``hg-build`` for native, container and other existing jobs. The same separation
applies on macOS. This lets native and language jobs overlap without scheduling
two native conformance jobs against the same fixed Docker names or ports.
Do not add ``hg-build`` to the dedicated language runner.

Each instance needs its own runner installation, work directory, tool cache,
``SCCACHE_DIR`` and ``SCCACHE_SERVER_PORT``. Otherwise one job's cleanup or
``sccache --stop-server`` can interrupt the other. Divide the host's compiler
budget between the services and set test concurrency for each role. For example,
a 24-core host can run two services with 12 compiler workers each, eight native
tests and six language tests. Benchmark the complete jobs because serial code
generation and linking still limit an individual build.

On Linux, apply CPU and memory limits to the shared account slice so both
services and their rootless containers fit within the host's aggregate budget.
Keep the existing event guard on every instance. Provision both role labels
before enabling self-hosted routing.

Self-hosted macOS runner
------------------------

The macOS legs of ``native-cpp`` and ``language`` can use a private Apple Silicon
build host. Set the repository variable ``HGRAPH_SELF_HOSTED_MACOS`` to ``true``
to select ``self-hosted``, ``macOS`` and ``ARM64`` runners. Native jobs require
``hg-build``; language jobs require ``hg-language``.
The Linux variable ``HGRAPH_SELF_HOSTED`` remains independent. An unset or false
macOS variable selects ``macos-26``; fork pull requests always use hosted runners.
Disable the variable before taking the host offline. Already queued jobs must
be cancelled and rerun to pick up that change.

Provision a dedicated, unprivileged account and a root-owned ``launchd`` service
that runs it independently of an interactive login. Use the same root-owned
repository event guard described above, including terminating rejected workers
before unconditional workflow steps can run. On macOS, inspect worker ancestry
through ``ps`` rather than Linux's ``/proc`` filesystem. Validate the rejection
path on the actual host before enabling routing. Keep the configured hook path
free of spaces: the runner invokes it as shell text. A root-owned alias can
provide a suitable path to a script in a directory containing spaces.

The host needs a supported macOS version, a matching current Apple compiler and
SDK, ``python3.12`` on the service's ``PATH``, and permission to debug its own
test processes with LLDB. The Mac jobs create a fresh virtual environment under
``RUNNER_TEMP``; ``setup-python`` assumes a hosted account's cache path on macOS. Validate a breakpoint stop and successful process
exit from the actual service context before routing jobs. An SSH-only check is
insufficient: the service needs an audit session owned by the runner account,
and macOS developer authorization rejects a locked normal account. Use a
normal account credential with key-only SSH management. Any privileged session
launcher must drop privileges before executing runner or repository code.
Pin the service's developer directory and SDK
together, so login-shell overrides cannot mix incompatible toolchain versions.
The language job installs its pinned ``clang-format`` Python wheel under the
runner account; it does not require administrative Homebrew access.

The service may set ``HGRAPH_BUILD_PARALLELISM`` and
``HGRAPH_TEST_PARALLELISM`` to positive integers, as on Linux. Normal CPU and
I/O priority suits a dedicated builder; lower priority is an optional preference
for an interactive machine, rather than an aggregate resource limit.

The persistent-runner temporary-directory, sccache startup and micromamba cleanup
rules above apply to macOS too. Homebrew packaging and release wheel jobs retain
their hosted environments. In particular, validation on a newer private macOS
host does not replace release compatibility checks on the hosted target version.
If FileVault is enabled, a person must unlock the startup volume after reboot
before the runner service becomes available.

Downstream Native Extensions
----------------------------

The Python wheel builds ``hgraph_runtime``, ``hgraph_wiring``, ``hgraph_stdlib``,
and the nanobind bridge runtime as shared libraries. The ``_hgraph`` bridge and
downstream native modules must use those same libraries so process-wide type,
operator, plan, and nanobind conversion registries have exactly one instance.
Linking the wheel's runtime statically into another extension is unsupported
because it creates an isolated registry universe that Python wiring cannot see.

The wheel includes public headers and a relocatable ``hgraphConfig.cmake``.
A downstream scikit-build project can add Python's ``purelib`` directory to
``CMAKE_PREFIX_PATH`` and pass its ``lib*/cmake/hgraph`` subdirectories as
``HINTS`` to ``find_package(hgraph CONFIG REQUIRED)``. Explicit hints avoid
depending on CMake's platform-specific ``lib`` versus ``lib64`` prefix
expansion. The project can then use
``hgraph_add_python_module(name STABLE_ABI sources...)`` before linking the
module to ``hgraph::core``. The helper applies nanobind's extension settings
while linking the wheel's shared ``hgraph::nanobind`` runtime; calling
``nanobind_add_module(NB_SHARED)`` directly would create a second runtime.
The SDK config requires the exact nanobind release used to build its shared
runtime (2.13.0 for hgraph 0.8), since nanobind's C++ runtime ABI can change
between releases.
Native modules should be installed beside ``_hgraph``. The helper applies a
relative runtime search path to the wheel's platform-selected library directory
(``lib`` or ``lib64``), using ``@loader_path`` on macOS and ``$ORIGIN`` on ELF
systems.

A native executable linked to the wheel's Python-enabled shared runtime has a
different hosting contract. Extension modules obtain stable-ABI symbols from
the interpreter that imports them, while an executable has no importing
interpreter. Link that executable to its selected Python embedding library with
the installed SDK helper::

   add_executable(application main.cpp)
   target_link_libraries(application PRIVATE hgraph::core)
   hgraph_link_python_embedding(application)

The helper resolves ``Development.Embed`` only when called, retains that
library under ELF ``--as-needed`` linkage, and only links the given executable.
Do not use it for extension modules; doing so would bind an otherwise
stable-ABI module to one Python minor. The application remains responsible for
initializing Python before it executes Python-authored nodes.
The installed ``hgraph::core`` target also carries the Arrow, Compute, and
Acero shared libraries supplied by that environment's compatible ``pyarrow``
installation. Native code can therefore construct ``Frame`` and ``Series``
values through the public Arrow API without relying on indirect DSO linkage;
the same shared Arrow objects remain private implementation dependencies of
the hgraph libraries themselves.

Conan package
-------------

``conanfile.py`` at the repository root packages the shared-library SDK for
Conan 2 consumers: the shared hgraph libraries, public headers, debugger
support, and the project's own ``hgraphConfig.cmake``. Conan does not
generate a competing CMake config (``cmake_find_mode`` is ``none``);
consumers call ``find_package(hgraph CONFIG)`` against the packaged config,
so the SDK helpers (``hgraph_add_python_module``, dependency pinning)
behave identically to a plain CMake install. Dependencies (fmt, spdlog,
simdjson, date/tz, Arrow 25 with compute + acero, all shared) come from
Conan Center; the named-zone backend is pinned to ``date`` for
deterministic behaviour across platforms, and the Python bridge is out of
scope — wheels remain the Python distribution channel. fmt, spdlog and
Arrow are declared with transitive headers and libraries because the
public headers include them (``hgraph::options`` links them for
consumers); simdjson and date/tz are implementation details and stay
private to the package.

Build and test the package locally with::

   CMAKE_POLICY_VERSION_MINIMUM=3.5 conan create . --build=missing \
       -s "arrow/*:compiler.cppstd=gnu20" -s "&:compiler.cppstd=gnu23"

The per-package standards matter: hgraph itself requires C++23, Arrow's
recipe requires (and is only validated at) C++20, and the remaining
dependencies build at the profile default. ``CMAKE_POLICY_VERSION_MINIMUM``
works around transitive recipes (bzip2) whose ``cmake_minimum_required``
predates CMake 4. The version is derived from the latest bare git tag
(the version authority; commits past the tag get a ``.dev<n>`` suffix, and
``pyproject.toml`` is only the no-git fallback) and is passed to the build
as ``HGRAPH_RELEASE_VERSION``; native consumers pin the exact version.
Reachable 0.5 tags from the preserved Python-first history are floored to
the 0.8 line for pre-tag development packages. See the compatibility policy
in :doc:`release_readiness`. ``test_package/`` holds the consumer exercised by
``conan create``. Both the build and the generated config guard the split
``ArrowCompute``/``ArrowAcero`` packages behind target-existence checks
because Conan's Arrow defines all three target namespaces from the single
``Arrow`` config.

First-party extension distributions
-----------------------------------

First-party extensions live under ``extensions/`` in the same repository but
remain separate CMake and Python distributions.  The root
``uv`` workspace makes them selectable without adding an extension dependency
to core ``hgraph``.  With the matching installed hgraph SDK discoverable, an
extension can be built independently, for example::

   CMAKE_PREFIX_PATH=/path/to/hgraph/sdk \
     uv build --wheel --package hgraph-kafka --python 3.12

   CMAKE_PREFIX_PATH=/path/to/hgraph/sdk \
     uv build --wheel --package hgraph-analytics --python 3.12

   CMAKE_PREFIX_PATH=/path/to/hgraph/sdk \
     uv build --wheel --package hgraph-web --python 3.12

   CMAKE_PREFIX_PATH=/path/to/hgraph/sdk \
     uv build --wheel --package hgraph-persistence --python 3.12

The Kafka C++ targets can also be included in a repository build with
``HGRAPH_BUILD_KAFKA_EXTENSION=ON``.  That option is off by default: a normal
core configure neither resolves nor links librdkafka.  A standalone native
consumer instead configures ``extensions/kafka`` against the installed
``hgraph`` CMake package and links ``hgraph::kafka``.

The fetched Kafka client requires OpenSSL development headers and libraries
and always builds with ``WITH_SSL=ON``. Configuration fails if OpenSSL is
unavailable instead of producing a client without TLS. For example, install
``libssl-dev`` on Debian/Ubuntu or ``openssl-devel`` on the manylinux build
image before building. A system-provided RdKafka package must also include
SSL support; ``hgraph_kafka_ssl_tests`` checks the linked client's features.
Wheel builds link OpenSSL statically on macOS and Windows; Linux wheel repair
bundles the shared OpenSSL libraries.

The C++-first analytics package follows the same boundary without an external
client library. ``HGRAPH_BUILD_ANALYTICS_EXTENSION=ON`` includes it in a
repository build; standalone consumers find ``hgraph-analytics`` and link
``hgraph::analytics``. Its wheel contains the native library, public headers,
and CMake package as well as the stable-ABI Python registration module, so the
same distribution is usable by C++ and Python authoring environments.

Linux web wheels require position-independent static OpenSSL archives. The
manylinux job builds a checksum-pinned OpenSSL 3.5 LTS release for this purpose.
The web module hides these archive symbols so loading Parquet or another TLS
user first cannot substitute a different crypto implementation. Standalone
native web builds continue to use the selected system OpenSSL package.

The web and persistence packages have the same shape.
``HGRAPH_BUILD_WEB_EXTENSION=ON`` and ``HGRAPH_BUILD_PERSISTENCE_EXTENSION=ON``
include them in a repository build; standalone consumers find ``hgraph-web`` or
``hgraph-persistence`` and link ``hgraph::web`` or ``hgraph::persistence``. Both
options are off by default, so a normal core configure resolves neither their
dependencies nor their targets.

Installed-package graph smoke tests must connect every operator output they
intend to retain to a sink, or expose it as a compiled child graph output.
Discarding the result of a wiring call is not a runtime root: a sinkless
top-level graph is correctly pruned to zero nodes. Validate the extension
``test_package`` consumers as well as the core installed-SDK consumer; the
core consumer alone does not exercise extension graph fixtures.

For persistence that default carries a design rule rather than a convenience:
durable-store policy — Parquet and S3 detection, the recording option
vocabularies — belongs to the extension, so a core configure resolves neither
(RFC 0025). The ``Native C++ / Linux core-only`` leg in ``native-cpp.yml``
builds core with every extension off and fails if the configure resolves
Parquet at all, because the other native legs force the extensions on and
would not notice the dependency coming back.

Each extension owns its nested ``pyproject.toml``, CMake package configuration,
and tests. Cross-cutting changes are tested against core at the same commit,
while the resulting wheels remain separate distribution artifacts. During the
current release line, core, Kafka, analytics, web, and persistence are
co-versioned and co-released: a bare ``<version>`` tag validates that the
version is new for all five packages, restamps their distributions, and
publishes each package. Independent extension tags are intentionally not part
of this release workflow.

The Kafka PEP 517 build requirements include ``hgraph>=0.8.39`` because its standalone
CMake configure consumes the installed core SDK.  In-repository CI installs
the core wheel built from the same commit and builds Kafka without a second
isolated environment; published Kafka source distributions provision the
declared core SDK in their normal isolated build environment.

Open Design Items
-----------------

- Decide when to split runtime, system nodes, schema, and Python bridge into separate targets.
- Decide whether tests should use a bundled test framework or depend on system packages.
- Decide whether the shared extension ABI needs an explicit compatibility
  version independent of the Python distribution version; this is assessed in
  :doc:`extension_policy`.

Missing native dependencies
---------------------------

``HGRAPH_FETCH_MISSING_DEPENDENCIES=ON`` is the default for the producer and
installed native SDK consumers. Missing supported fmt and spdlog packages use
the same pinned FetchContent recipes; SDK consumers also fetch missing
simdjson. ``HGRAPH_FETCH_DATE`` also defaults to ``ON`` for a missing date/tz
package. The native acceptance preset explicitly fetches simdjson. Keep missing
package fetching enabled on clean validation hosts. An offline/package-manager build
can disable fetching after providing compatible CMake packages.

Arrow remains an explicit external dependency. ``HGRAPH_USE_PYARROW_ARROW=ON``
uses an existing compatible PyArrow installation and the selected
``Python_EXECUTABLE`` for discovery, without linking the Python runtime.
Producer and native SDK consumer share this discovery implementation. Arrow,
ArrowCompute and ArrowAcero are discovered independently: an existing target
for one component does not suppress discovery of the others. Existing component
targets are preserved, including with explicit PyArrow discovery. The
installed language consumer test passes that explicit choice through, so it
cannot accidentally rely on a different globally installed Arrow package.
