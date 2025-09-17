# Base image
FROM node:20-slim

# Create app directory
WORKDIR /app

# Copy package files
COPY package*.json ./

# Install dependencies
RUN npm install --production

# Copy all files
COPY . .

# Expose ports
EXPOSE 1883 8883 3001

# Start broker
CMD ["node", "brokerSE.js"]
