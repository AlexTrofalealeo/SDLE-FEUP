# Makefile for running FastAPI clients

# Default values
CLIENT_ID ?= 1
PORT ?= 8000

UVICORN=uvicorn
PYTHON=python

# Run a single client
run-client:
	@echo "Starting client $(CLIENT_ID) on port $(PORT)"
	@set CLIENT_ID=$(CLIENT_ID) && $(UVICORN) api:app --port $(PORT) --reload

# Run proxy (if you have a separate proxy app)
run-proxy:
	@echo "Starting proxy..."
	@$(PYTHON) proxy.py

# Run servers
launch-servers:
	@echo "Launching all servers via launch_servers.bat..."
	@launch_servers.bat
