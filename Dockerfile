# Use a lightweight Node.js image
FROM node:18-alpine

# Set the working directory inside the container
WORKDIR /app

# 1. Install Dependencies
# We copy package.json first to leverage Docker caching
COPY package.json package-lock.json* ./
RUN npm install --production

# 2. Copy the Application Code
# Copy specific files to keep it clean
COPY index.js .
COPY registry.js .

# 3. Copy the Configuration/Definitions
# We need these to know how to spawn workers
COPY workers/ ./workers/

# 4. Default Flow (Optional, serves as a fallback)
COPY flow.json .

# 5. Environment Defaults (Can be overridden by Docker Compose)
ENV NODE_ENV=production
ENV DOCKER_SOCKET_PATH=/var/run/docker.sock
ENV NATS_URL=nats://nats_server:4222

# Start the engine
CMD ["node", "index.js"]
