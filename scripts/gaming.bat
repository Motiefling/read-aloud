@echo off
rem Gaming mode for read-aloud: gaming on / off / auto / status (see readaloud/apps/cli/gaming.py)
cd /d "%~dp0.."
python -m readaloud.apps.cli.gaming %*
