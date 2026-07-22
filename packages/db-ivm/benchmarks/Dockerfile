# Containerized benchmark runner (build context: packages/db-ivm).
#   docker build -f benchmarks/Dockerfile -t db-ivm-bench .
#   docker run --rm --cpus=1 --memory=1g --memory-swap=1g \
#     -e DBIVM_AGG=groupby db-ivm-bench b1
FROM node:24-slim
# GNU time for external wall/CPU/max-RSS measurement if desired
RUN apt-get update \
    && apt-get install -y --no-install-recommends time \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
# Runtime dependencies of the built package
RUN npm init -y >/dev/null 2>&1 && npm pkg set type=module && npm install --no-audit --no-fund fractional-indexing@^3.2.0 sorted-btree@^1.8.1 >/dev/null 2>&1
# Requires a prior `pnpm --filter @tanstack/db-ivm build` on the host.
COPY dist ./dist
COPY benchmarks/bench.mjs benchmarks/reference.mjs ./benchmarks/
RUN printf '#!/bin/sh\nexec node --max-old-space-size=768 --max-semi-space-size=32 /app/benchmarks/bench.mjs "$@"\n' > /app/bench \
    && chmod +x /app/bench
ENTRYPOINT ["/app/bench"]
CMD ["b1"]
