FROM node:22-alpine
WORKDIR /app
COPY package.json package-lock.json ./
COPY packages ./packages
COPY services ./services
COPY dashboard ./dashboard
COPY scripts ./scripts
RUN npm ci && npm run build -w dashboard
ENV NODE_ENV=production
EXPOSE 4700
CMD ["node", "services/gateway/src/index.js"]
