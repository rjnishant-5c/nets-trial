# syntax=docker/dockerfile:1.6

# ---------- Builder stage ----------
FROM node:22-alpine AS builder

WORKDIR /app

# Install pnpm via corepack (shipped with Node 22).
RUN corepack enable && corepack prepare pnpm@latest --activate

COPY package.json pnpm-lock.yaml ./
RUN pnpm install --frozen-lockfile

COPY tsconfig.json ./
COPY src ./src
RUN pnpm build

# Drop dev dependencies for the runtime stage.
RUN pnpm install --prod --frozen-lockfile

# ---------- Runtime stage ----------
FROM node:22-alpine AS runtime

WORKDIR /app

COPY --from=builder /app/node_modules ./node_modules
COPY --from=builder /app/dist ./dist
COPY --from=builder /app/package.json ./package.json

# SERVICE selects which service this image runs (producer, logger, ...).
# Pass via `docker build --build-arg SERVICE=<name>` or compose `args`.
ARG SERVICE
ENV SERVICE=${SERVICE}

# Shell-form CMD so $SERVICE expands at container startup from ENV.
# Exec-form would treat "$SERVICE" as a literal argv element.
CMD ["sh", "-c", "node dist/services/$SERVICE/index.js"]
