# The single entry point: everything in this repo runs through a make target,
# and `make help` lists them. A ticket that adds a command adds a target here
# (with a ## line), not a step in the README.

ifneq ($(filter 3.%,$(MAKE_VERSION)),)
$(error GNU Make 4+ is required, this is $(MAKE_VERSION); on macOS: brew install make, then see the README)
endif

SHELL := bash
.SHELLFLAGS := -eu -o pipefail -c
MAKEFLAGS += --warn-undefined-variables --no-builtin-rules
.DEFAULT_GOAL := help

RUN := poetry run
# Extra pytest arguments, e.g. make test PYTEST_ARGS="-k makefile".
PYTEST_ARGS ?=

# Arguments for make generate, e.g. GENERATE_ARGS="--provider stripe --count 5".
GENERATE_ARGS ?=

# Arguments for make replay, e.g. REPLAY_ARGS="--provider stripe --apply".
REPLAY_ARGS ?=

# Arguments for make demo-local, e.g. DEMO_ARGS="--count 600 --seed 7 --outage 0.1".
DEMO_ARGS ?=

# Extra arguments for sam build, e.g. make build SAM_BUILD_ARGS=--use-container.
SAM_BUILD_ARGS ?=
# Design note section 13: one region for everything.
REGION := eu-west-2
# SAM CLI sends usage metrics unless told not to: off for every recipe, here and in CI.
export SAM_CLI_TELEMETRY := 0


# The first line of every recipe that talks to AWS. STAGE and AWS_PROFILE must
# be given on the make command line and not be empty. Values exported in your
# shell don't count, so a leftover `export AWS_PROFILE=...` can't aim a command.
require-aws = $(foreach v,STAGE AWS_PROFILE,$(if $(and $(filter command line,$(origin $v)),$($v)),,$(error make $@ talks to AWS: pass $v explicitly, e.g. make $@ STAGE=dev AWS_PROFILE=<profile>)))

.PHONY: help
## List every target (the default when you run plain `make`).
help:
	@awk '/^## / { description = substr($$0, 4); next } \
		/^[a-zA-Z0-9_-]+:/ { \
			split($$0, target, ":"); \
			if (description != "") printf "  make %-14s %s\n", target[1], description; \
			description = "" \
		}' $(MAKEFILE_LIST)

.PHONY: install
## Install exactly what poetry.lock lists, plus the project itself.
install:
	poetry sync

.PHONY: fmt
## Sort imports and format the code with Ruff.
fmt:
	$(RUN) ruff check --select I --fix .
	$(RUN) ruff format .

.PHONY: lint
## Lint with Ruff and cfn-lint, and fail on code that make fmt would change.
lint:
	$(RUN) ruff check .
	$(RUN) ruff format --check .
	$(RUN) cfn-lint

.PHONY: typecheck
## Type-check src/ and tests/ with strict mypy.
typecheck:
	$(RUN) mypy

.PHONY: test
## Run the tests; coverage goes to the terminal, coverage.xml and htmlcov/ (PYTEST_ARGS="-k name" narrows them).
test:
	$(RUN) pytest --cov=webhook_gateway --cov-report=term-missing --cov-report=xml --cov-report=html $(PYTEST_ARGS)

.PHONY: check
## Run lint, typecheck and test; stops at the first that fails.
check: lint typecheck test

.PHONY: hooks
## Install the git hooks (ruff, mypy, file checks, gitleaks); once per clone.
hooks:
	$(RUN) pre-commit install --install-hooks

.PHONY: scan-secrets
## Scan every commit in the git history for secrets with gitleaks.
scan-secrets:
	$(RUN) pre-commit run gitleaks-history --hook-stage manual --verbose

.PHONY: schema
## Regenerate schemas/envelope.v1.json from the Envelope model; commit the result.
schema:
	$(RUN) python -m webhook_gateway.common.write_schema schemas/envelope.v1.json

.PHONY: generate
## Print signed synthetic webhooks as JSON Lines; needs SIGNING_SECRET (GENERATE_ARGS="--provider stripe").
generate:
	@$(RUN) python -m webhook_gateway.synthetic.cli $(GENERATE_ARGS)

.PHONY: demo-local
## Run a few hundred generated webhooks through the whole gateway in moto: no AWS account needed.
demo-local:
	@$(RUN) python -m webhook_gateway.local.demo $(DEMO_ARGS)

.PHONY: drills
## Run the failure drills in moto; each must do what docs/reliability.md records.
drills:
	@$(RUN) python -m webhook_gateway.local.drills

.PHONY: validate
## Check template.yaml with SAM's translator and cfn-lint; needs no AWS account.
validate:
	sam validate --lint --region $(REGION)

.PHONY: build
## Bundle each function into .aws-sam/ (needs python3.14 on PATH, or SAM_BUILD_ARGS=--use-container).
build:
	poetry export --only main --format requirements.txt --output src/requirements.txt
	sam build $(SAM_BUILD_ARGS)

.PHONY: dlq-inspect
## Count a stage's DLQ by provider, error type and age; shows no payload (STAGE, AWS_PROFILE).
dlq-inspect:
	$(require-aws)
	@AWS_PROFILE=$(AWS_PROFILE) AWS_DEFAULT_REGION=$(REGION) $(RUN) python -m webhook_gateway.replay.cli inspect --stage $(STAGE)

.PHONY: replay
## Send DLQ messages back to the queue; a dry run unless REPLAY_ARGS has --apply (STAGE, AWS_PROFILE).
replay:
	$(require-aws)
	@AWS_PROFILE=$(AWS_PROFILE) AWS_DEFAULT_REGION=$(REGION) $(RUN) python -m webhook_gateway.replay.cli replay --stage $(STAGE) $(REPLAY_ARGS)
