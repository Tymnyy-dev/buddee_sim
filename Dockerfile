FROM node:22-bookworm-slim
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev
COPY simulator.mjs ./
COPY web ./web
USER node
ENV SIM_HOST=0.0.0.0
EXPOSE 8090
CMD ["node", "simulator.mjs"]
