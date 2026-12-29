# Tests the packed wheel on Windows, from the directory where artifacts/ and tests/ are
# unpacked: the Python suite, then the installed Python extension and native consumers.
. "$PSScriptRoot/windows.ps1"
$wheel = Get-One "artifacts/wheel-windows/hgraph-*.whl"
Run tar -xf artifacts/setup-windows/source.tar
Set-Location source
$env:UV_PROJECT_ENVIRONMENT = "$env:HGL_AI_BUILD_DIR/venv"
$env:UV_LINK_MODE = "copy"
Run uv sync --quiet --frozen --extra test --extra python --no-install-workspace --no-build --managed-python --python 3.12
$python = "$env:UV_PROJECT_ENVIRONMENT/Scripts/python.exe"
Run uv pip install --quiet --python $python --no-index --no-deps $wheel
Run uv pip check --python $python
Run $python -c "import importlib.metadata as m, _hgraph; print(m.version('hgraph'), _hgraph.__file__)"
Run $python -m pytest python/tests -q -m "not wip and not integration" "--junitxml=$env:HGL_AI_BUILD_DIR/pytest.xml"
Run $python tests/python_extension_consumer/check.py
Run $python tests/install_consumer/check.py
