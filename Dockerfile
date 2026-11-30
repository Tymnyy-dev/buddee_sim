FROM node:22-bookworm-slim AS build
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci
COPY tsconfig.json ./
COPY src ./src
RUN npm run build

FROM node:22-bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 postgresql-client \
    && rm -rf /var/lib/apt/lists/* \
    && install -d -m 700 -o node -g node /var/lib/buddee-datasets
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev
COPY --from=build /app/dist ./dist
COPY src/web/index.html src/web/login.html src/web/style.css ./src/web/
COPY import_data.py ./
USER node
ENV SIM_HOST=0.0.0.0
EXPOSE 8090
CMD ["node", "dist/simulator.js"]
