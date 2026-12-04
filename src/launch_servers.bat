@echo off
set SERVER_SCRIPT=server.py

start cmd /k "title Server 3500 & python %SERVER_SCRIPT% 3500"
start cmd /k "title Server 3501 & python %SERVER_SCRIPT% 3501"
start cmd /k "title Server 3502 & python %SERVER_SCRIPT% 3502"
start cmd /k "title Server 3503 & python %SERVER_SCRIPT% 3503"
start cmd /k "title Server 3504 & python %SERVER_SCRIPT% 3504"

echo 5 servers launched.