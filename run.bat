@echo off
rem Local development: Kafka in WSL in its own window, then the client here. Closing that window stops Kafka.
rem "%~dp0." rather than "%~dp0": a trailing backslash before the closing quote escapes it.
cd /d "%~dp0"
start "Kafka (local)" wsl.exe --cd "%~dp0." -e bash scripts/kafka-local.sh
bun install
bun run index.ts
