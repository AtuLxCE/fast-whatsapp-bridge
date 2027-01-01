FROM node:22-bookworm-slim
WORKDIR /app
COPY package.json package-lock.json tsconfig.json ./
COPY sdk ./sdk
COPY examples ./examples
RUN npm ci --ignore-scripts && npm run build && npm prune --omit=dev
USER node
CMD ["node", "dist/examples/server.js"]
