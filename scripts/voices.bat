@echo off
rem Your own narrator voices: voices add NAME / list / remove ID (see readaloud/apps/cli/voices.py)
cd /d "%~dp0.."
if not defined READ_ALOUD_CONFIG if exist config.worker.yaml set READ_ALOUD_CONFIG=config.worker.yaml
python -m readaloud.apps.cli.voices %*
