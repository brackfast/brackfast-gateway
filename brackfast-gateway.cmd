@echo off
rem For the console: .\brack + Tab completes this name. Runs the gateway from source, as "uv run brackfast-gateway".
uv run --project "%~dp0." brackfast-gateway %*
