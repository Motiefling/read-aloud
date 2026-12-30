@echo off
rem Gaming mode for read-aloud: gaming on / off / auto / status (see readaloud/apps/cli/gaming.py)
cd /d "%~dp0.."
if not defined READ_ALOUD_CONFIG if exist config.worker.yaml set READ_ALOUD_CONFIG=config.worker.yaml
python -m readaloud.apps.cli.gaming %*
