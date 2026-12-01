# Webhook Gateway
[![CI](https://github.com/Cwazycodes/multi-provider-webhook-gateway/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Cwazycodes/multi-provider-webhook-gateway/actions/workflows/ci.yml?query=branch%3Amain)

A secure, reliable webhook gateway built with Python.

**Status:** Work in progress.

## Overview

This project aims to provide a secure gateway for receiving,
validating, processing and forwarding webhooks.

## Development

You need Python 3.14 (via pyenv), Poetry 2 and GNU Make 4 or newer. macOS
ships Make 3.81, which the Makefile refuses: run `brew install make` and put
`$(brew --prefix)/opt/make/libexec/gnubin` first on your `PATH`.

```bash
make install   # once, after cloning
make hooks     # once, after cloning: checks and secret-scans every commit
make check     # lint, typecheck and test
make demo-local  # the whole gateway on generated webhooks, in moto: no AWS account needed
make drills      # the failure drills, in moto: docs/reliability.md records what each does
make help      # every other command
```

Every command in this repo is a make target, so `make help` is the full list.
