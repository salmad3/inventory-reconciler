PYTHON ?= python3
RUFF ?= ruff
GO ?= go
PROFILE ?= smoke

.PHONY: test stress lint verify gateway-test gateway-load verify-all

test:
	$(PYTHON) -m unittest discover -v

stress:
	$(PYTHON) -m tests.stress

lint:
	$(RUFF) format --check .
	$(RUFF) check .

verify: lint test stress

gateway-test:
	cd gateway && $(GO) vet ./...
	cd gateway && TEST_PYTHON="$(PYTHON)" $(GO) test -race -count=1 -timeout=180s ./...

gateway-load:
	cd gateway && TEST_PYTHON="$(PYTHON)" GATEWAY_LOAD="$(PROFILE)" $(GO) test -v -count=1 -timeout=15m -run '^TestGatewayLoad$$' .

verify-all: verify gateway-test
