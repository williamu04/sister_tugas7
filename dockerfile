# Lightweight Node.js image
FROM node:22-alpine

WORKDIR /app

# Copy package files
COPY package*.json ./

# Install dependencies
RUN npm install --production

# Copy server code
COPY server.js .

# Expose port
EXPOSE 4000

# Run server
CMD ["npm", "start"]
