FROM node:18-alpine
WORKDIR /app
COPY package.json ./
RUN npm install
# Source code is bind-mounted at /app/src at runtime (nodemon watches it)
CMD ["node_modules/.bin/nodemon", "--watch", "src", "--delay", "1", "src/server.js"]
