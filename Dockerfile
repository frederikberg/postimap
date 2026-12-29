FROM node:26-alpine AS builder
WORKDIR /app
COPY package*.json ./
RUN npm ci
COPY . .
RUN npm run build

FROM node:26-alpine AS production
WORKDIR /app
COPY --from=builder /app/dist ./dist
COPY --from=builder /app/package*.json ./
COPY --from=builder /app/config ./config
RUN npm ci --omit=dev
USER node
EXPOSE 8090
# No HEALTHCHECK: it would run a process in this container, which the service reports as a
# stranger. Ask GET /healthz and /readyz from outside.
CMD ["node", "--disable-sigusr1", "--disable-warning=ExperimentalWarning", "dist/index.js"]
