# ─────────────────────────────────────────────────────────────────────────────
# Serverless-Native Stream Processing — Makefile
#
#   make up            bring the whole stack up (one command)
#   make down          tear it all down (removes volumes)
#   make demo          run the deterministic correctness test (100 msgs/30 dups -> 70)
#   make load          run a ramped load test
#   make chaos-redis   kill Redis under load, prove no data loss
#   make chaos-function kill a function replica under load
#   make logs          tail logs from all services
#   make ps            show service status
#   make test          run python unit tests
# ─────────────────────────────────────────────────────────────────────────────

COMPOSE := docker compose
SCALE   ?= 1

# Ensure a .env exists (compose reads it automatically).
.PHONY: env
env:
	@test -f .env || (cp .env.example .env && echo "Created .env from .env.example")

# ─── Lifecycle ───────────────────────────────────────────────────────────────
.PHONY: up
up: env
	$(COMPOSE) up -d --build --scale function=$(SCALE)
	@echo ""
	@echo "Waiting for services to become healthy..."
	@$(MAKE) --no-print-directory wait-healthy
	@echo ""
	@echo "Stack is up. URLs:"
	@echo "  Grafana    : http://localhost:3000  (dashboard: Stream Processing)"
	@echo "  Prometheus : http://localhost:9090"
	@echo "  Jaeger     : http://localhost:16686"
	@echo ""
	@echo "Run the demo:  make demo"

# Bring up only the infrastructure (kafka, redis, observability) — used while
# building/verifying individual services.
.PHONY: infra
infra: env
	$(COMPOSE) up -d kafka kafka-init redis jaeger prometheus grafana

.PHONY: down
down:
	$(COMPOSE) down -v --remove-orphans

.PHONY: restart
restart: down up

.PHONY: ps
ps:
	$(COMPOSE) ps

.PHONY: logs
logs:
	$(COMPOSE) logs -f --tail=100

# Wait until kafka + redis report healthy (best-effort, bounded).
.PHONY: wait-healthy
wait-healthy:
	@for i in $$(seq 1 30); do \
	  state=$$($(COMPOSE) ps kafka --format '{{.Health}}' 2>/dev/null); \
	  rstate=$$($(COMPOSE) ps redis --format '{{.Health}}' 2>/dev/null); \
	  if [ "$$state" = "healthy" ] && [ "$$rstate" = "healthy" ]; then \
	    echo "kafka + redis healthy"; exit 0; \
	  fi; \
	  echo "  ... waiting ($$i): kafka=$$state redis=$$rstate"; sleep 3; \
	done; \
	echo "WARN: services did not all report healthy in time; check 'make ps'"

# ─── Scaling ─────────────────────────────────────────────────────────────────
.PHONY: scale
scale: env
	$(COMPOSE) up -d --build --scale function=$(SCALE) function invoker
	@echo "Scaled function to $(SCALE) replicas."

# ─── Demo / load / chaos ─────────────────────────────────────────────────────
.PHONY: demo
# A per-invocation prefix keeps the assertion exact even on a stack that has
# already processed earlier runs (no topic wipe needed).
demo: DEMO_PREFIX := demo-$(shell date +%s)
demo:
	$(COMPOSE) run --rm loadgen producer.py --count 100 --duplicates 30 --prefix $(DEMO_PREFIX)
	$(COMPOSE) run --rm loadgen verify_output.py --expect-unique 70 --expect-total 100 --prefix $(DEMO_PREFIX)

.PHONY: load
load:
	$(COMPOSE) run --rm loadgen producer.py --rate $(RATE) --duration $(DURATION)

.PHONY: chaos-redis
chaos-redis:
	bash chaos/kill-redis.sh

.PHONY: chaos-function
chaos-function:
	bash chaos/crash-function.sh

# ─── Tests ───────────────────────────────────────────────────────────────────
.PHONY: test
test:
	$(COMPOSE) run --rm --no-deps --entrypoint "" function python -m pytest -q

RATE     ?= 200
DURATION ?= 30
