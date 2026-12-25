FROM node:24-alpine
RUN apk add --no-cache python3 tzdata
WORKDIR /app
COPY package.json package-lock.json LICENSE DEPENDENCIES.md ./
RUN npm ci --omit=dev
COPY src.js ./
COPY feeds ./feeds
COPY examples ./examples
RUN mkdir -p /app/data/lines && chown -R node:node /app/data
USER node
ENV NODE_ENV=production
EXPOSE 3102
CMD ["node", "src.js"]
